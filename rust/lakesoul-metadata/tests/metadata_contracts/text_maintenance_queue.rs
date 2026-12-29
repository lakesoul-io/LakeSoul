// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL integration tests for the per-column text maintenance queue.
//!
//! Text targets live in `text_maintenance_queue` while the legacy
//! `maintenance_queue` keeps its original key so old vector workers can keep
//! running during a rolling upgrade.  These tests exercise both sides.

use std::time::Duration;

use lakesoul_common::{CatalogSegment, IndexKind};
use lakesoul_metadata::error::Result;
use lakesoul_metadata::index_catalog::CommitMode;
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceState};
use lakesoul_metadata::text_maintenance::{
    TEXT_CATCHUP, TEXT_INDEX_EPOCH, TextMaintenanceRequest, TextMaintenanceState,
    text_target,
};
use lakesoul_metadata::{
    DaoType, MetaDataClient, PARAM_DELIM, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY,
    QueryType, pg_config_from_env,
};
use lakesoul_metadata_proto::entity::TableInfo;

const TTL: Duration = Duration::from_secs(30);

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn new_table_info(tag: &str, columns: &[&str]) -> TableInfo {
    let table_name = format!("text_queue_{tag}_{}", uuid::Uuid::new_v4().simple());
    let configs = columns
        .iter()
        .map(|column| serde_json::json!({"column": column}))
        .collect::<Vec<_>>();
    let properties = serde_json::json!({
        "index_maintenance": "deferred",
        "text_index_columns": serde_json::to_string(&configs).unwrap(),
    })
    .to_string();
    TableInfo {
        table_id: format!("table_{}", uuid::Uuid::new_v4()),
        table_path: format!("file:///tmp/lakesoul-text-queue-tests/{table_name}"),
        table_name,
        table_namespace: "default".to_string(),
        table_schema: "[]".to_string(),
        table_schema_arrow_ipc: Vec::new(),
        table_schema_arrow_ipc_json_hash: String::new(),
        properties,
        partitions: String::new(),
        domain: "public".to_string(),
        ..Default::default()
    }
}

async fn create_table(
    client: &MetaDataClient,
    tag: &str,
    columns: &[&str],
) -> Result<TableInfo> {
    let info = new_table_info(tag, columns);
    client.create_table(info.clone()).await?;
    Ok(info)
}

async fn cleanup_table(client: &MetaDataClient, info: &TableInfo) -> Result<()> {
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
}

fn request(
    info: &TableInfo,
    partition: &str,
    column: &str,
    version: i32,
) -> TextMaintenanceRequest {
    TextMaintenanceRequest::new(
        &info.table_id,
        partition,
        column,
        version,
        TEXT_INDEX_EPOCH,
        0,
    )
    .unwrap()
}

async fn force_retry_due(
    client: &MetaDataClient,
    info: &TableInfo,
    target: &str,
) -> Result<()> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    let changed = guard
        .execute(
            "update text_maintenance_queue set next_run_at = clock_timestamp() - interval '1 second' \
             where table_id = $1 and target = $2 and state = 'backoff'",
            QueryType::RW,
            &[&info.table_id, &target],
        )
        .await?;
    assert_eq!(changed, 1);
    Ok(())
}

async fn expire_lease(
    client: &MetaDataClient,
    info: &TableInfo,
    claim: &lakesoul_metadata::text_maintenance::TextMaintenanceClaim,
) -> Result<()> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    let changed = guard
        .execute(
            "update text_maintenance_queue set lease_until = clock_timestamp() - interval '1 second' \
             where table_id = $1 and partition_desc = $2 and target = $3 \
               and lease_owner = $4 and lease_token = $5",
            QueryType::RW,
            &[
                &info.table_id,
                &claim.partition_desc,
                &claim.target,
                &claim.owner,
                &claim.lease_token,
            ],
        )
        .await?;
    assert_eq!(changed, 1);
    Ok(())
}

async fn legacy_vector_row_count(client: &MetaDataClient, table_id: &str) -> Result<i64> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    Ok(guard
        .query_opt(
            "select count(*) from public.maintenance_queue where table_id = $1",
            QueryType::RW,
            &[&table_id],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or(0))
}

#[tokio::test]
async fn text_targets_isolate_columns_and_keep_the_legacy_vector_queue_working()
-> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let observer = MetaDataClient::from_env().await?;
    let info = create_table(&client, "isolate", &["body", "title"]).await?;

    // An old worker's SQL must still work: the legacy queue keeps its
    // (table_id, partition_desc) key and no target column.
    let pool = client.pooled_client();
    {
        let guard = pool.lock().await;
        guard
            .execute(
                "insert into public.maintenance_queue \
                   (table_id, partition_desc, desired_source_version, desired_index_epoch, \
                    requested_actions, state, priority) \
                 values ($1, '', 1, 0, $2, 'pending', 0) \
                 on conflict (table_id, partition_desc) do update set \
                   desired_source_version = greatest(maintenance_queue.desired_source_version, excluded.desired_source_version), \
                   requested_actions = maintenance_queue.requested_actions | excluded.requested_actions",
                QueryType::RW,
                &[&info.table_id, &MaintenanceActions::INDEX_CATCHUP.bits()],
            )
            .await?;
    }

    let body_target = text_target("body")?;
    let title_target = text_target("title")?;
    client
        .ensure_text_maintenance(&request(&info, "", "body", 3))
        .await?;
    client
        .ensure_text_maintenance(&request(&info, "", "title", 4))
        .await?;

    // Text claims only see text targets from the new queue.
    let claims = client
        .claim_text_maintenance("text-owner", Some(&info.table_id), 10, TTL)
        .await?;
    assert_eq!(claims.len(), 2, "one claim per configured column");
    let mut targets = claims
        .iter()
        .map(|claim| claim.target.clone())
        .collect::<Vec<_>>();
    targets.sort();
    assert_eq!(targets, vec![body_target.clone(), title_target.clone()]);
    assert!(
        claims.iter().all(|claim| claim.partition_desc.is_empty()),
        "text claims keep the real partition description"
    );
    assert!(
        claims
            .iter()
            .all(|claim| claim.actions == TEXT_CATCHUP && claim.attempts == 1),
        "text claims carry exactly TEXT_CATCHUP"
    );

    // The legacy vector worker still claims only its own row, and completing
    // it does not advance or clear either text target.
    let vector_claims = client
        .claim_maintenance_actions_for_table(
            "legacy-vector-owner",
            &info.table_id,
            10,
            TTL,
            MaintenanceActions::INDEX_CATCHUP,
        )
        .await?;
    assert_eq!(vector_claims.len(), 1, "legacy vector claim still works");
    assert_eq!(vector_claims[0].partition_desc, "");
    assert!(client.complete_maintenance(&vector_claims[0]).await?);
    assert_eq!(legacy_vector_row_count(&observer, &info.table_id).await?, 1);

    let body_claim = claims
        .iter()
        .find(|claim| claim.target == body_target)
        .unwrap()
        .clone();
    assert!(client.complete_text_maintenance(&body_claim).await?);

    let body = client
        .text_maintenance_status(&info.table_id, "", &body_target)
        .await?
        .expect("body target row");
    assert_eq!(body.state, TextMaintenanceState::Idle);
    assert_eq!(body.completed_source_version, 3);
    assert_eq!(body.requested_actions.bits(), 0);
    let title = client
        .text_maintenance_status(&info.table_id, "", &title_target)
        .await?
        .expect("title target row");
    assert_eq!(
        title.state,
        TextMaintenanceState::Running,
        "completing body must not touch title"
    );
    assert_eq!(title.completed_source_version, -1);
    assert_eq!(title.requested_actions, TEXT_CATCHUP);

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn reconcile_preserves_backoff_attempts_and_error_details() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "backoff", &["body"]).await?;
    let target = text_target("body")?;

    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 5))
        .await?;
    let claim = client
        .claim_text_maintenance("owner-a", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("target claim");
    assert!(
        client
            .fail_text_maintenance(&claim, "transient storage error")
            .await?
    );

    let failed = client
        .text_maintenance_status(&info.table_id, "-5", &target)
        .await?
        .expect("backoff status");
    assert_eq!(failed.state, TextMaintenanceState::Backoff);
    assert_eq!(failed.attempts, 1);
    assert_eq!(
        failed.last_error.as_deref(),
        Some("transient storage error")
    );
    assert_eq!(failed.desired_source_version, 5);
    assert_eq!(failed.completed_source_version, -1);
    let original_next_run = failed.next_run_at;

    // Reconcile sees a newer partition version while the target is in
    // backoff.  It must coalesce desired work without clearing retry state.
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 6))
        .await?;
    let reconciled = client
        .text_maintenance_status(&info.table_id, "-5", &target)
        .await?
        .expect("backoff status after reconcile");
    assert_eq!(reconciled.state, TextMaintenanceState::Backoff);
    assert_eq!(reconciled.attempts, 1);
    assert_eq!(
        reconciled.last_error.as_deref(),
        Some("transient storage error")
    );
    assert_eq!(reconciled.next_run_at, original_next_run);
    assert_eq!(reconciled.desired_source_version, 6);

    force_retry_due(&client, &info, &target).await?;
    let retry = client
        .claim_text_maintenance("owner-b", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("retry claim");
    assert_eq!(
        retry.attempts, 2,
        "claim increments the preserved attempt count"
    );
    assert_eq!(retry.source_version, 6);
    assert!(client.complete_text_maintenance(&retry).await?);
    let idle = client
        .text_maintenance_status(&info.table_id, "-5", &target)
        .await?
        .expect("idle status");
    assert_eq!(idle.state, TextMaintenanceState::Idle);
    assert_eq!(idle.completed_source_version, 6);
    assert_eq!(idle.attempts, 0);
    assert_eq!(idle.last_error, None);

    // Work arriving for an idle target starts a fresh attempt with no stale
    // error or delay from the previous backoff.
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 7))
        .await?;
    let pending = client
        .text_maintenance_status(&info.table_id, "-5", &target)
        .await?
        .expect("pending status");
    assert_eq!(pending.state, TextMaintenanceState::Pending);
    assert_eq!(pending.attempts, 0);
    assert_eq!(pending.desired_source_version, 7);
    assert_eq!(pending.requested_actions, TEXT_CATCHUP);

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn completed_target_bounds_progress_receipts_and_keeps_the_latest() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "receipts", &["body"]).await?;
    let target = text_target("body")?;

    for version in 1..=10 {
        client
            .ensure_text_maintenance(&request(&info, "", "body", version))
            .await?;
        let claim = client
            .claim_text_maintenance("receipt-owner", Some(&info.table_id), 1, TTL)
            .await?
            .pop()
            .expect("target claim");
        assert!(
            client
                .record_text_maintenance_progress(
                    &claim,
                    &serde_json::json!({
                        "phase": "text_catchup",
                        "built_shards": 1,
                        "built_at_unix_ms": version,
                    }),
                )
                .await?
        );
        assert!(client.complete_text_maintenance(&claim).await?);
    }

    let status = client
        .text_maintenance_status(&info.table_id, "", &target)
        .await?
        .expect("completed target");
    assert_eq!(status.state, TextMaintenanceState::Idle);
    assert_eq!(status.completed_source_version, 10);
    let receipts = status.progress["targets"]
        .as_object()
        .expect("targets object");
    assert_eq!(
        receipts.len(),
        8,
        "progress must keep only the newest receipts: {receipts:?}"
    );
    let latest = format!("v10:e{TEXT_INDEX_EPOCH}");
    let oldest = format!("v1:e{TEXT_INDEX_EPOCH}");
    assert_eq!(
        receipts[&latest]["built_at_unix_ms"], 10,
        "the newest receipt must be preserved"
    );
    assert!(
        !receipts.contains_key(&oldest),
        "the oldest receipt must be pruned: {receipts:?}"
    );

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn releasing_a_claim_keeps_the_completed_watermark_unchanged() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "release", &["body"]).await?;
    let target = text_target("body")?;
    client
        .ensure_text_maintenance(&request(&info, "", "body", 4))
        .await?;
    let claim = client
        .claim_text_maintenance("release-owner", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("claim");
    assert!(
        client
            .record_text_maintenance_progress(
                &claim,
                &serde_json::json!({"phase": "maintenance_off"})
            )
            .await?
    );
    assert!(client.release_text_maintenance(&claim).await?);
    let status = client
        .text_maintenance_status(&info.table_id, "", &target)
        .await?
        .expect("released status");
    assert_eq!(status.state, TextMaintenanceState::Pending);
    assert_eq!(status.desired_source_version, 4);
    assert_eq!(status.completed_source_version, -1);
    assert!(status.lease_owner.is_none());
    assert!(
        client
            .claim_text_maintenance("next-owner", Some(&info.table_id), 1, TTL)
            .await?
            .iter()
            .any(|claim| claim.owner == "next-owner"),
        "a released target must be claimable again"
    );

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn fenced_text_claims_cannot_heartbeat_record_progress_or_complete() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "fence", &["body"]).await?;
    let target = text_target("body")?;

    client
        .ensure_text_maintenance(&request(&info, "", "body", 2))
        .await?;
    let stale = client
        .claim_text_maintenance("stale-owner", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("first claim");
    expire_lease(&client, &info, &stale).await?;
    let fresh = client
        .claim_text_maintenance("fresh-owner", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("reclaimed claim");
    assert!(
        fresh.lease_token > stale.lease_token,
        "reclaim allocates a higher fencing token from the shared sequence"
    );

    assert!(!client.heartbeat_text_maintenance(&stale, TTL).await?);
    assert!(
        !client
            .record_text_maintenance_progress(
                &stale,
                &serde_json::json!({"phase": "stale"})
            )
            .await?
    );
    assert!(!client.complete_text_maintenance(&stale).await?);
    assert!(!client.fail_text_maintenance(&stale, "late failure").await?);
    let still_running = client
        .text_maintenance_status(&info.table_id, "", &target)
        .await?
        .expect("running status");
    assert_eq!(still_running.state, TextMaintenanceState::Running);
    assert_eq!(still_running.lease_owner.as_deref(), Some("fresh-owner"));
    assert_eq!(still_running.progress["targets"], serde_json::json!({}));

    assert!(
        client
            .record_text_maintenance_progress(
                &fresh,
                &serde_json::json!({"phase": "text_catchup", "built_shards": 0}),
            )
            .await?
    );
    assert!(client.heartbeat_text_maintenance(&fresh, TTL).await?);
    assert!(client.complete_text_maintenance(&fresh).await?);
    assert!(
        !client.complete_text_maintenance(&stale).await?,
        "a stale claim cannot overwrite a completed target"
    );
    let idle = client
        .text_maintenance_status(&info.table_id, "", &target)
        .await?
        .expect("idle status");
    assert_eq!(idle.state, TextMaintenanceState::Idle);
    assert_eq!(idle.completed_source_version, 2);
    assert_eq!(
        idle.progress["targets"][fresh.target_key()]["phase"],
        "text_catchup"
    );

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn legacy_vector_queue_keeps_its_original_schema_contract() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "legacy-schema", &["body"]).await?;

    // Assert the old schema contract directly: old PK, no target column.  This
    // is the rolling-compatibility guarantee the user required.
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    let pk = guard
        .query_opt(
            "select pg_get_constraintdef(oid) from pg_constraint \
             where conrelid = 'public.maintenance_queue'::regclass and contype = 'p'",
            QueryType::RW,
            &[],
        )
        .await?
        .expect("legacy queue primary key")
        .get::<_, String>(0);
    assert_eq!(pk, "PRIMARY KEY (table_id, partition_desc)");
    let has_target = guard
        .query_opt(
            "select exists (select 1 from information_schema.columns \
             where table_schema = 'public' and table_name = 'maintenance_queue' and column_name = 'target')",
            QueryType::RW,
            &[],
        )
        .await?
        .expect("target column probe")
        .get::<_, bool>(0);
    assert!(
        !has_target,
        "legacy maintenance_queue must not gain a target column"
    );
    drop(guard);

    // A legacy enqueue with ON CONFLICT (table_id, partition_desc) must work,
    // and the old claim path must still see the row.
    let legacy = lakesoul_metadata::maintenance::MaintenanceRequest::new(
        &info.table_id,
        "",
        1,
        0,
        MaintenanceActions::INDEX_CATCHUP,
        0,
    )?;
    client.enqueue_maintenance(&legacy).await?;
    let claimed = client
        .claim_maintenance_actions_for_table(
            "legacy-owner",
            &info.table_id,
            1,
            TTL,
            MaintenanceActions::INDEX_CATCHUP,
        )
        .await?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].actions, MaintenanceActions::INDEX_CATCHUP);
    assert!(client.complete_maintenance(&claimed[0]).await?);
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("legacy row");
    assert_eq!(status.state, MaintenanceState::Idle);
    assert_eq!(status.completed_source_version, 1);
    assert_eq!(legacy_vector_row_count(&client, &info.table_id).await?, 1);

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn bypassrls_service_role_cannot_claim_owner_only_text_targets() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let admin = MetaDataClient::from_env().await?;
    let role_available: bool = {
        let pool = admin.pooled_client();
        let guard = pool.lock().await;
        let connection = guard.get(QueryType::RW).await?;
        connection
            .query_one(
                "select exists (select 1 from pg_catalog.pg_roles \
                    where rolname = 'base_super_admin_role' and rolbypassrls) \
                 and pg_catalog.pg_has_role(current_user, 'base_super_admin_role', 'USAGE')",
                &[],
            )
            .await?
            .get(0)
    };
    if !role_available {
        eprintln!("skipping text queue RBAC test: base_super_admin_role is unavailable");
        return Ok(());
    }

    let info = create_table(&admin, "bypassrls-claim", &["body"]).await?;
    admin
        .ensure_text_maintenance(&request(&info, "-5", "body", 3))
        .await?;
    let config = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
    let worker = MetaDataClient::from_config(
        format!("{config} options='-c role=base_super_admin_role'"),
        None,
    )
    .await?;
    let error = worker
        .claim_text_maintenance("bypassrls-worker", Some(&info.table_id), 1, TTL)
        .await
        .expect_err("a BYPASSRLS-only role must not claim the owner-only text queue");
    let message = error.to_string();
    assert!(
        message.contains("permission denied") || message.contains("owner-only"),
        "unexpected claim error for a BYPASSRLS-only role: {message}"
    );

    cleanup_table(&admin, &info).await?;
    Ok(())
}

#[tokio::test]
async fn dropping_a_partition_removes_its_text_targets() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "partition-drop", &["body"]).await?;
    let target = text_target("body")?;
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        guard
            .execute(
                "insert into public.partition_info \
                   (table_id, partition_desc, version, commit_op, snapshot, expression) \
                 values ($1, $2, $3, 'AppendCommit', array[]::uuid[], '')",
                QueryType::RW,
                &[&info.table_id, &"-5", &7i32],
            )
            .await?;
    }
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 7))
        .await?;
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_some(),
        "the target must be queued before the partition is dropped"
    );

    let dropped = client
        .execute_update_raw(
            DaoType::DeletePartitionInfoByTableIdAndPartitionDesc as i32,
            [info.table_id.as_str(), "-5"].join(PARAM_DELIM),
        )
        .await?;
    assert_eq!(dropped, 1, "one partition row must be deleted");
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_none(),
        "a re-created partition must not inherit the old completion watermark"
    );
    assert!(
        client
            .get_all_partition_info(&info.table_id)
            .await?
            .is_empty(),
        "the dropped partition must be gone"
    );

    // Re-creating the partition restarts its version sequence at a value far
    // below the dropped lifetime's completed watermark.  The new target must
    // start fresh rather than inheriting old completion.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        guard
            .execute(
                "insert into public.partition_info \
                   (table_id, partition_desc, version, commit_op, snapshot, expression) \
                 values ($1, $2, $3, 'AppendCommit', array[]::uuid[], '')",
                QueryType::RW,
                &[&info.table_id, &"-5", &1i32],
            )
            .await?;
    }
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 1))
        .await?;
    let recreated = client
        .text_maintenance_status(&info.table_id, "-5", &target)
        .await?
        .expect("re-created target");
    assert_eq!(
        recreated.state,
        TextMaintenanceState::Pending,
        "the re-created target must be pending despite the old completed version"
    );
    assert_eq!(recreated.desired_source_version, 1);
    assert_eq!(recreated.completed_source_version, -1);

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn purging_an_old_partition_version_keeps_text_targets() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "partition-version-purge", &["body"]).await?;
    let target = text_target("body")?;
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        guard
            .execute(
                "insert into public.partition_info \
                   (table_id, partition_desc, version, commit_op, snapshot, expression, timestamp) \
                 values ($1, $2, $3, 'AppendCommit', array[]::uuid[], '', $4)",
                QueryType::RW,
                &[&info.table_id, &"-5", &1i32, &10i64],
            )
            .await?;
        guard
            .execute(
                "insert into public.partition_info \
                   (table_id, partition_desc, version, commit_op, snapshot, expression, timestamp) \
                 values ($1, $2, $3, 'AppendCommit', array[]::uuid[], '', $4)",
                QueryType::RW,
                &[&info.table_id, &"-5", &2i32, &20i64],
            )
            .await?;
    }
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 2))
        .await?;

    let purged_old = client
        .execute_update_raw(
            DaoType::DeletePreviousVersionPartition as i32,
            [info.table_id.as_str(), "-5", "10"].join(PARAM_DELIM),
        )
        .await?;
    assert_eq!(purged_old, 1, "only the old partition version is purged");
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_some(),
        "purging history must not clear a target while the partition version is live"
    );

    let purged_last = client
        .execute_update_raw(
            DaoType::DeletePreviousVersionPartition as i32,
            [info.table_id.as_str(), "-5", "20"].join(PARAM_DELIM),
        )
        .await?;
    assert_eq!(purged_last, 1, "the last partition version is purged");
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_none(),
        "the target is cleared once no partition version remains"
    );

    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn dropping_a_table_cascades_its_text_targets() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "table-drop", &["body"]).await?;
    let target = text_target("body")?;
    client
        .ensure_text_maintenance(&request(&info, "-5", "body", 3))
        .await?;
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_some(),
        "the target must be queued before the table is dropped"
    );

    client.delete_table_by_table_info_cascade(&info).await?;
    assert!(
        client
            .text_maintenance_status(&info.table_id, "-5", &target)
            .await?
            .is_none(),
        "the text queue row must cascade with its table"
    );
    Ok(())
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
struct TestSegment {
    filename: String,
}

impl CatalogSegment for TestSegment {
    fn filename(&self) -> &str {
        &self.filename
    }

    fn sort_key(&self) -> (u64, u64) {
        (0, 0)
    }
}

#[tokio::test]
async fn stale_text_claim_cannot_publish_an_index_commit() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "publish-fence", &["body"]).await?;
    client
        .ensure_text_maintenance(&request(&info, "", "body", 2))
        .await?;
    let stale = client
        .claim_text_maintenance("stale-owner", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("first claim");
    expire_lease(&client, &info, &stale).await?;
    let fresh = client
        .claim_text_maintenance("fresh-owner", Some(&info.table_id), 1, TTL)
        .await?
        .pop()
        .expect("reclaimed claim");

    let catalog = client.index_catalog::<TestSegment>(IndexKind::Text);
    let prefix = format!(
        "{}/_text_index/body/0/0",
        info.table_path
            .trim_end_matches('/')
            .trim_start_matches("file://")
    );
    let segments = vec![TestSegment {
        filename: "test.split".to_string(),
    }];
    let error = catalog
        .commit_with_text_claim(&prefix, b"{}", &segments, CommitMode::Delta, &stale)
        .await
        .expect_err("an expired claim must not publish");
    assert!(matches!(
        error,
        lakesoul_metadata::LakeSoulMetaDataError::TextMaintenanceClaimLost
    ));
    assert!(
        format!("{error}").contains("claim expired or was replaced"),
        "unexpected publication error: {error}"
    );
    assert!(
        catalog.resolve(&prefix).await?.is_none(),
        "the rejected transaction must not leave a shard commit"
    );

    let published = catalog
        .commit_with_text_claim(&prefix, b"{}", &segments, CommitMode::Delta, &fresh)
        .await?;
    assert_eq!(published.version, 1);

    cleanup_table(&client, &info).await?;
    Ok(())
}
