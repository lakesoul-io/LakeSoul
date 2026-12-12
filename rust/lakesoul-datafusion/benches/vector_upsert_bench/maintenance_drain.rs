// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Explicit current-head drain probe for the benchmark harness.
//!
//! The caller has already stopped every writer and recorded the ACK boundaries
//! (`ack_started` local monotonic instant and `ack_unix_ms` wall clock). This
//! module only reads the primary metadata: the Native partition frontier, the
//! vector source head proofs and the durable maintenance queue. It never
//! claims, leases, enqueues, completes or writes anything, and it deliberately
//! does not infer the API ACK from any Native commit timestamp.

use super::*;
use lakesoul_metadata::index_source::IndexSourceHeadToken;
use lakesoul_metadata::maintenance::{MaintenanceState, MaintenanceStatus};

/// Poll cadence for one drain observation. The sleep is intentionally inside
/// the `ack_started.elapsed()` window: a caller's timeout covers observation
/// time, every metadata read and the backoff between polls.
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Wait until the vector index is visibly current for `expected_version`.
///
/// A sample is ready only when all of the following hold:
/// - the Native partition frontier still equals `expected_version` and its
///   snapshot identity is non-empty (writes stopped; the frontier must not move);
/// - exactly `expected_buckets` canonical vector bucket prefixes derive from the
///   expected active `files`;
/// - every prefix has a head proof with `visibility_complete`,
///   `table_guard_current`, and `source_partition_version`,
///   `current_partition_version` and `index_epoch` equal to the expected
///   version/epoch;
/// - the maintenance queue is idle, has no requested actions and no lease, and
///   both desired/completed source versions and index epochs equal the expected
///   version/epoch.
///
/// Every observation emits a `maintenance_drain` event with status
/// `waiting`, `ok` or `timeout`. On success the helper resolves a fresh
/// `index_state` array (from the caller-supplied expected files), requires all
/// shards to be present with at least one segment, records the elapsed time
/// after that final resolution, emits `status="ok"` and returns the array.
/// Timeout and incomplete-index situations emit their event and return `Err`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn wait_for_current(
    client: &MetaDataClient,
    def: &TableInfo,
    files: &[String],
    expected_buckets: usize,
    expected_version: i32,
    ack_started: Instant,
    ack_unix_ms: u64,
    timeout_ms: u64,
    reporter: &mut Reporter,
) -> BenchResult<Value> {
    if expected_buckets == 0 {
        return Err(
            "maintenance drain requires at least one expected vector bucket".into(),
        );
    }
    let timeout = Duration::from_millis(timeout_ms);
    let epoch = i64::try_from(lakesoul_datafusion::vector_index::vector_index_epoch(
        &def.properties,
    ))
    .map_err(|_| "vector index epoch does not fit i64".to_string())?;
    let mut prefixes =
        derive_index_prefixes(files, &def.table_path, IndexKind::Vector, VECTOR);
    prefixes.sort();
    if prefixes.len() != expected_buckets {
        return Err(format!(
            "maintenance drain derived {} canonical vector bucket prefixes from {} files, expected {}",
            prefixes.len(),
            files.len(),
            expected_buckets
        ));
    }
    let bucket_prefixes: Vec<String> = prefixes
        .iter()
        .map(|(prefix, _bucket)| prefix.clone())
        .collect();
    let catalog = client.vector_index_catalog();
    let store = catalog.source_store().await;

    let mut last_partition = String::new();
    let mut last_queue: Option<MaintenanceStatus> = None;
    let mut last_all_proofs_current = false;
    let mut last_ready_heads = 0usize;
    let mut last_pending_heads: Vec<String> = Vec::new();

    loop {
        let remaining = timeout.saturating_sub(ack_started.elapsed());
        if remaining.is_zero() {
            emit_drain(
                reporter,
                "timeout",
                def,
                &last_partition,
                expected_version,
                expected_buckets,
                last_all_proofs_current,
                last_ready_heads,
                &last_pending_heads,
                &last_queue,
                ack_unix_ms,
                duration_ms(ack_started),
                Some("maintenance drain exceeded its timeout".to_string()),
            )?;
            return Err(format!(
                "maintenance drain timed out after {timeout_ms} ms waiting for source version {expected_version}"
            ));
        }

        // One complete observation is bounded by the remaining ACK window. A
        // timeout here is a real drain timeout, not a retryable read error.
        let observed = tokio::time::timeout(remaining, async {
            let partitions = client
                .get_all_partition_info(&def.table_id)
                .await
                .map_err(|error| format!("maintenance drain partition read: {error}"))?;
            let [partition] = partitions.as_slice() else {
                return Err(
                    "maintenance drain requires exactly one Native partition".to_string()
                );
            };
            if partition.table_id != def.table_id
                || partition.partition_desc != "-5"
                || partition.snapshot.is_empty()
            {
                return Err(format!(
                    "Native frontier identity changed during maintenance drain: table={} partition={} snapshot_len={}",
                    partition.table_id,
                    partition.partition_desc,
                    partition.snapshot.len()
                ));
            }
            if partition.version != expected_version {
                return Err(format!(
                    "Native frontier moved after writes stopped: expected version {expected_version}, observed {}",
                    partition.version
                ));
            }
            let heads = store
                .head_tokens(&bucket_prefixes)
                .await
                .map_err(|error| format!("maintenance drain head read: {error}"))?;
            let queue = client
                .maintenance_status(&def.table_id, &partition.partition_desc)
                .await
                .map_err(|error| format!("maintenance drain queue read: {error}"))?;
            Ok::<_, String>((partition.partition_desc.clone(), heads, queue))
        })
        .await;

        let (partition_desc, heads, queue) = match observed {
            Err(_) => {
                emit_drain(
                    reporter,
                    "timeout",
                    def,
                    &last_partition,
                    expected_version,
                    expected_buckets,
                    last_all_proofs_current,
                    last_ready_heads,
                    &last_pending_heads,
                    &last_queue,
                    ack_unix_ms,
                    duration_ms(ack_started),
                    Some(
                        "maintenance drain observation exceeded its timeout".to_string(),
                    ),
                )?;
                return Err(format!(
                    "maintenance drain timed out after {timeout_ms} ms waiting for source version {expected_version}"
                ));
            }
            Ok(Err(error)) => {
                emit_drain(
                    reporter,
                    "waiting",
                    def,
                    &last_partition,
                    expected_version,
                    expected_buckets,
                    false,
                    0,
                    &[],
                    &last_queue,
                    ack_unix_ms,
                    duration_ms(ack_started),
                    Some(error.clone()),
                )?;
                return Err(error);
            }
            Ok(Ok(observation)) => observation,
        };

        let mut ready_heads = 0usize;
        let mut pending_heads = Vec::new();
        for prefix in &bucket_prefixes {
            match heads.get(prefix) {
                Some(head) if head_is_current(head, expected_version, epoch) => {
                    ready_heads += 1;
                }
                _ => pending_heads.push(prefix.clone()),
            }
        }
        let all_proofs_current = ready_heads == expected_buckets;
        let queue_settled = queue
            .as_ref()
            .is_some_and(|status| queue_is_settled(status, expected_version, epoch));

        last_partition = partition_desc;
        last_queue = queue;
        last_all_proofs_current = all_proofs_current;
        last_ready_heads = ready_heads;
        last_pending_heads = pending_heads;

        if all_proofs_current && queue_settled {
            // Resolve a fresh index view only after both the proofs and the
            // queue settled. `case_complete.index_state` is a pre-drain snapshot
            // and must not be reused for this decision. The final catalogue read
            // is bounded by the same ACK deadline; a slow read must not turn a
            // timed-out drain into a successful one.
            let remaining = timeout.saturating_sub(ack_started.elapsed());
            if remaining.is_zero() {
                emit_drain(
                    reporter,
                    "timeout",
                    def,
                    &last_partition,
                    expected_version,
                    expected_buckets,
                    all_proofs_current,
                    ready_heads,
                    &last_pending_heads,
                    &last_queue,
                    ack_unix_ms,
                    duration_ms(ack_started),
                    Some("maintenance drain reached its deadline before the final index read".to_string()),
                )?;
                return Err(format!(
                    "maintenance drain timed out after {timeout_ms} ms waiting for source version {expected_version}"
                ));
            }
            let state = match tokio::time::timeout(
                remaining,
                super::index_state(&catalog, files, &def.table_path),
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    emit_drain(
                        reporter,
                        "timeout",
                        def,
                        &last_partition,
                        expected_version,
                        expected_buckets,
                        all_proofs_current,
                        ready_heads,
                        &last_pending_heads,
                        &last_queue,
                        ack_unix_ms,
                        duration_ms(ack_started),
                        Some(
                            "maintenance drain final index read exceeded its timeout"
                                .to_string(),
                        ),
                    )?;
                    return Err(format!(
                        "maintenance drain timed out after {timeout_ms} ms waiting for source version {expected_version}"
                    ));
                }
            };
            if ack_started.elapsed() >= timeout {
                emit_drain(
                    reporter,
                    "timeout",
                    def,
                    &last_partition,
                    expected_version,
                    expected_buckets,
                    all_proofs_current,
                    ready_heads,
                    &last_pending_heads,
                    &last_queue,
                    ack_unix_ms,
                    duration_ms(ack_started),
                    Some(
                        "maintenance drain deadline passed during the final index read"
                            .to_string(),
                    ),
                )?;
                return Err(format!(
                    "maintenance drain timed out after {timeout_ms} ms waiting for source version {expected_version}"
                ));
            }
            let incomplete = incomplete_index_state(&state, expected_buckets);
            emit_drain(
                reporter,
                if incomplete.is_none() {
                    "ok"
                } else {
                    "waiting"
                },
                def,
                &last_partition,
                expected_version,
                expected_buckets,
                all_proofs_current,
                ready_heads,
                &last_pending_heads,
                &last_queue,
                ack_unix_ms,
                duration_ms(ack_started),
                incomplete.clone(),
            )?;
            return match incomplete {
                None => Ok(state),
                Some(error) => Err(error),
            };
        }

        emit_drain(
            reporter,
            "waiting",
            def,
            &last_partition,
            expected_version,
            expected_buckets,
            all_proofs_current,
            ready_heads,
            &last_pending_heads,
            &last_queue,
            ack_unix_ms,
            duration_ms(ack_started),
            None,
        )?;
        tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
    }
}

fn head_is_current(
    head: &IndexSourceHeadToken,
    expected_version: i32,
    epoch: i64,
) -> bool {
    head.visibility_complete
        && head.table_guard_current
        && head.source_partition_version == Some(expected_version)
        && head.current_partition_version == Some(expected_version)
        && head.index_epoch == Some(epoch)
}

fn queue_is_settled(
    queue: &MaintenanceStatus,
    expected_version: i32,
    epoch: i64,
) -> bool {
    queue.state == MaintenanceState::Idle
        && queue.requested_actions.bits() == 0
        && queue.lease_owner.is_none()
        && queue.desired_source_version == expected_version
        && queue.completed_source_version == expected_version
        && queue.desired_index_epoch == epoch
        && queue.completed_index_epoch == epoch
}

/// The pre-drain `case_complete.index_state` may omit shards whose publish is
/// still in flight. The drain result must be the complete layout: exactly the
/// expected buckets, each present with at least one segment. Fewer segments are
/// never treated as success.
fn incomplete_index_state(state: &Value, expected_buckets: usize) -> Option<String> {
    let Some(shards) = state.as_array() else {
        return Some("maintenance drain index_state is not an array".to_string());
    };
    if shards.len() != expected_buckets {
        return Some(format!(
            "maintenance drain index_state has {} shards, expected {expected_buckets}",
            shards.len()
        ));
    }
    for shard in shards {
        if shard.get("present") != Some(&Value::Bool(true)) {
            return Some(format!(
                "maintenance drain shard {:?} is not present",
                shard.get("prefix")
            ));
        }
        if shard.get("segments").and_then(Value::as_u64).unwrap_or(0) == 0 {
            return Some(format!(
                "maintenance drain shard {:?} has no segments",
                shard.get("prefix")
            ));
        }
    }
    None
}

fn duration_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

/// The queue view intentionally omits the fencing lease token and the raw
/// progress receipt (both can carry internal cursor lease tokens). Everything
/// needed to diagnose a stuck drain is included.
fn queue_json(queue: &Option<MaintenanceStatus>) -> Value {
    let Some(queue) = queue.as_ref() else {
        return Value::Null;
    };
    let progress_targets = queue
        .progress
        .get("targets")
        .and_then(Value::as_object)
        .map_or(0, |targets| targets.len());
    json!({
        "table_id": queue.table_id.clone(),
        "partition": queue.partition_desc.clone(),
        "state": format!("{:?}", queue.state),
        "requested_actions": queue.requested_actions.bits(),
        "desired_source_version": queue.desired_source_version,
        "completed_source_version": queue.completed_source_version,
        "desired_index_epoch": queue.desired_index_epoch,
        "completed_index_epoch": queue.completed_index_epoch,
        "priority": queue.priority,
        "lease_owner": queue.lease_owner.clone(),
        "lease_until": queue.lease_until.as_ref().map(|value| value.to_rfc3339()),
        "attempts": queue.attempts,
        "next_run_at": queue.next_run_at.to_rfc3339(),
        "last_error": queue.last_error.clone(),
        "created_at": queue.created_at.to_rfc3339(),
        "updated_at": queue.updated_at.to_rfc3339(),
        "progress_targets": progress_targets,
    })
}

#[allow(clippy::too_many_arguments)]
fn emit_drain(
    reporter: &mut Reporter,
    status: &str,
    def: &TableInfo,
    partition: &str,
    source_version: i32,
    expected_buckets: usize,
    all_proofs_current: bool,
    ready_heads: usize,
    pending_heads: &[String],
    queue: &Option<MaintenanceStatus>,
    ack_unix_ms: u64,
    elapsed_ms: f64,
    error: Option<String>,
) -> BenchResult<()> {
    reporter.emit(json!({
        "event": "maintenance_drain",
        "status": status,
        "table": def.table_name.clone(),
        "table_id": def.table_id.clone(),
        "partition": partition,
        "source_version": source_version,
        "expected_buckets": expected_buckets,
        "all_proofs_current": all_proofs_current,
        "ready_heads": ready_heads,
        "pending_heads": pending_heads,
        "queue": queue_json(queue),
        "ack_unix_ms": ack_unix_ms,
        "observed_unix_ms": unix_ms(),
        "elapsed_ms": elapsed_ms,
        "error": error,
    }))
}

#[cfg(test)]
mod tests {
    use super::{head_is_current, incomplete_index_state};
    use lakesoul_metadata::index_source::IndexSourceHeadToken;
    use serde_json::json;

    fn head(
        source: Option<i32>,
        current: Option<i32>,
        epoch: Option<i64>,
        visible: bool,
        guarded: bool,
    ) -> IndexSourceHeadToken {
        IndexSourceHeadToken {
            commit_id: 1,
            generation: 1,
            version: 1,
            protocol_version: Some(1),
            source_partition_version: source,
            current_partition_version: current,
            index_epoch: epoch,
            codebook_id: None,
            visibility_complete: visible,
            table_guard_current: guarded,
        }
    }

    #[test]
    fn incomplete_state_accepts_complete_layout() {
        let state = json!([
            {"prefix": "a", "present": true, "segments": 1},
            {"prefix": "b", "present": true, "segments": 2}
        ]);
        assert_eq!(incomplete_index_state(&state, 2), None);
    }

    #[test]
    fn incomplete_state_rejects_wrong_bucket_count_or_shape() {
        let one = json!([{"prefix": "a", "present": true, "segments": 1}]);
        assert!(incomplete_index_state(&one, 2).is_some());
        assert!(incomplete_index_state(&json!({}), 2).is_some());
    }

    #[test]
    fn incomplete_state_rejects_absent_or_empty_shards() {
        let absent = json!([{"prefix": "a", "present": false}]);
        assert!(incomplete_index_state(&absent, 1).is_some());
        let empty = json!([{"prefix": "a", "present": true, "segments": 0}]);
        assert!(incomplete_index_state(&empty, 1).is_some());
        let missing_segments = json!([{"prefix": "a", "present": true}]);
        assert!(incomplete_index_state(&missing_segments, 1).is_some());
    }

    #[test]
    fn head_checker_requires_matching_current_proof() {
        assert!(head_is_current(
            &head(Some(7), Some(7), Some(2), true, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(None, Some(7), Some(2), true, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(Some(6), Some(7), Some(2), true, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(Some(7), Some(6), Some(2), true, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(Some(7), Some(7), Some(1), true, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(Some(7), Some(7), Some(2), false, true),
            7,
            2
        ));
        assert!(!head_is_current(
            &head(Some(7), Some(7), Some(2), true, false),
            7,
            2
        ));
    }
}
