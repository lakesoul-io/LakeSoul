// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL integration tests for the durable maintenance queue.
//!
//! These tests require the queue migration and an isolated `LAKESOUL_PG_*`
//! database. Each test creates and drops only its own UUID-named metadata table;
//! they deliberately do not call the crate-wide metadata cleanup.

use std::time::Duration;

use lakesoul_metadata::error::Result;
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceClaim, MaintenanceRequest, MaintenanceState,
    StagedIndexArtifact, complete_in_transaction, enqueue_in_transaction,
    record_progress_in_transaction, validate_claim_in_transaction,
};
use lakesoul_metadata::{MetaDataClient, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;
use serde_json::json;

fn new_table_info(tag: &str) -> TableInfo {
    let table_name = format!("maintenance_queue_{tag}_{}", uuid::Uuid::new_v4().simple());
    TableInfo {
        table_id: format!("table_{}", uuid::Uuid::new_v4()),
        table_path: format!("file:///tmp/lakesoul-maintenance-tests/{table_name}"),
        table_name,
        table_namespace: "default".to_string(),
        table_schema: "[]".to_string(),
        table_schema_arrow_ipc: Vec::new(),
        table_schema_arrow_ipc_json_hash: String::new(),
        properties: "{}".to_string(),
        partitions: String::new(),
        domain: "public".to_string(),
        ..Default::default()
    }
}

async fn create_table(client: &MetaDataClient, tag: &str) -> Result<TableInfo> {
    let info = new_table_info(tag);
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
    version: i32,
    epoch: i64,
    actions: MaintenanceActions,
    priority: i32,
) -> MaintenanceRequest {
    MaintenanceRequest::new(&info.table_id, "", version, epoch, actions, priority)
        .unwrap()
}

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn claim_one(
    client: &MetaDataClient,
    owner: &str,
    info: &TableInfo,
    ttl: Duration,
) -> Result<MaintenanceClaim> {
    Ok(client
        .claim_maintenance_for_partition(owner, &info.table_id, "", ttl)
        .await?
        .expect("the test partition should be claimable"))
}

async fn expire_lease(client: &MetaDataClient, claim: &MaintenanceClaim) -> Result<()> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    let changed = guard
        .execute(
            "update maintenance_queue set lease_until = clock_timestamp() - interval '1 second' \
             where table_id = $1 and partition_desc = $2 and lease_owner = $3 and lease_token = $4",
            QueryType::RW,
            &[
                &claim.table_id,
                &claim.partition_desc,
                &claim.owner,
                &claim.lease_token,
            ],
        )
        .await?;
    assert_eq!(changed, 1);
    Ok(())
}

async fn make_retry_due(client: &MetaDataClient, info: &TableInfo) -> Result<()> {
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    let changed = guard
        .execute(
            "update maintenance_queue set next_run_at = clock_timestamp() - interval '1 second' \
             where table_id = $1 and partition_desc = '' and state = 'backoff'",
            QueryType::RW,
            &[&info.table_id],
        )
        .await?;
    assert_eq!(changed, 1);
    Ok(())
}

#[tokio::test]
async fn enqueue_coalesces_and_dirty_completion_preserves_work() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let observer = MetaDataClient::from_env().await?;
    let info = create_table(&client, "coalesce").await?;
    let actions = MaintenanceActions::DATA_COMPACT | MaintenanceActions::INDEX_CATCHUP;

    // A rolled-back publication must not leave an orphan maintenance request.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        enqueue_in_transaction(
            &transaction,
            &request(&info, 99, 99, MaintenanceActions::RETRAIN, 100),
        )
        .await?;
        transaction.rollback().await?;
    }
    assert!(
        client
            .maintenance_status(&info.table_id, "")
            .await?
            .is_none()
    );

    // The first publication path can enqueue in the same transaction that
    // writes partition metadata.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        enqueue_in_transaction(
            &transaction,
            &request(&info, 2, 4, MaintenanceActions::DATA_COMPACT, 1),
        )
        .await?;
        transaction.commit().await?;
    }
    client
        .enqueue_maintenance(&request(&info, 4, 7, MaintenanceActions::INDEX_CATCHUP, 9))
        .await?;

    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("coalesced row");
    assert_eq!(status.desired_source_version, 4);
    assert_eq!(status.desired_index_epoch, 7);
    assert_eq!(status.requested_actions, actions);
    assert_eq!(status.priority, 9);
    assert_eq!(status.state, MaintenanceState::Pending);

    // A worker skips a due row held by another transaction instead of taking
    // the same work or blocking behind a long publication transaction.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        transaction
            .query_one(
                "select 1 from maintenance_queue where table_id = $1 and partition_desc = '' for update",
                &[&info.table_id],
            )
            .await?;
        assert!(
            observer
                .claim_maintenance_for_partition(
                    "worker-locked",
                    &info.table_id,
                    "",
                    Duration::from_secs(30),
                )
                .await?
                .is_none()
        );
        transaction.rollback().await?;
    }
    let claim = claim_one(&client, "worker-a", &info, Duration::from_secs(30)).await?;
    assert_eq!(claim.source_version, 4);
    assert_eq!(claim.index_epoch, 7);
    assert_eq!(claim.actions, actions);
    assert!(
        observer
            .claim_maintenance_for_partition(
                "worker-b",
                &info.table_id,
                "",
                Duration::from_secs(30),
            )
            .await?
            .is_none()
    );

    // The same action bit plus a new action arrives while the captured target
    // is running. Neither the newer target nor any action may be cleared.
    let dirty_actions =
        MaintenanceActions::DATA_COMPACT | MaintenanceActions::CONSOLIDATE;
    client
        .enqueue_maintenance(&request(&info, 5, 8, dirty_actions, 3))
        .await?;
    assert!(client.complete_maintenance(&claim).await?);

    let dirty = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("dirty row remains");
    assert_eq!(dirty.state, MaintenanceState::Pending);
    assert_eq!(dirty.desired_source_version, 5);
    assert_eq!(dirty.completed_source_version, 4);
    assert_eq!(dirty.desired_index_epoch, 8);
    assert_eq!(dirty.completed_index_epoch, 7);
    assert_eq!(
        dirty.requested_actions,
        MaintenanceActions::DATA_COMPACT
            | MaintenanceActions::INDEX_CATCHUP
            | MaintenanceActions::CONSOLIDATE
    );

    let next = claim_one(&client, "worker-a", &info, Duration::from_secs(30)).await?;
    assert_eq!((next.source_version, next.index_epoch), (5, 8));
    assert!(next.actions.contains(MaintenanceActions::CONSOLIDATE));
    // A new action at the same target must survive clearing the captured mask.
    client
        .enqueue_maintenance(&request(&info, 5, 8, MaintenanceActions::RETRAIN, 0))
        .await?;
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        assert!(complete_in_transaction(&transaction, &next).await?);
        transaction.commit().await?;
    }
    let new_action = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("uncaptured action remains queued");
    assert_eq!(new_action.state, MaintenanceState::Pending);
    assert_eq!(new_action.requested_actions, MaintenanceActions::RETRAIN);
    let last = claim_one(&client, "worker-b", &info, Duration::from_secs(30)).await?;
    assert_eq!(last.actions, MaintenanceActions::RETRAIN);
    assert!(client.complete_maintenance(&last).await?);
    let complete = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("completed row");
    assert_eq!(complete.state, MaintenanceState::Idle);
    assert_eq!(complete.requested_actions, MaintenanceActions::default());
    assert_eq!(complete.completed_source_version, 5);
    assert_eq!(complete.completed_index_epoch, 8);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn heartbeat_extends_lease_and_reclaim_fences_old_owner() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let observer = MetaDataClient::from_env().await?;
    let info = create_table(&client, "lease").await?;
    client
        .enqueue_maintenance(&request(&info, 3, 2, MaintenanceActions::DATA_COMPACT, 0))
        .await?;

    let stale = claim_one(&client, "worker-a", &info, Duration::from_secs(5)).await?;
    let previous_lease_until = stale.lease_until.clone();
    assert!(
        client
            .heartbeat_maintenance(&stale, Duration::from_secs(30))
            .await?
    );
    let extended = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("running row");
    assert!(extended.lease_until.unwrap() > previous_lease_until);
    assert!(
        observer
            .claim_maintenance_for_partition(
                "worker-b",
                &info.table_id,
                "",
                Duration::from_secs(1),
            )
            .await?
            .is_none()
    );

    expire_lease(&client, &stale).await?;
    let current = claim_one(&observer, "worker-b", &info, Duration::from_secs(5)).await?;
    assert!(current.lease_token > stale.lease_token);
    assert!(
        !client
            .heartbeat_maintenance(&stale, Duration::from_secs(5))
            .await?
    );
    assert!(!client.fail_maintenance(&stale, "stale failure").await?);
    assert!(
        !client
            .record_maintenance_progress(&stale, &json!({"data_published": true}))
            .await?
    );
    assert!(!client.complete_maintenance(&stale).await?);
    assert!(observer.complete_maintenance(&current).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn recreated_partition_row_fences_same_owner_stale_claim() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "recreated").await?;
    client
        .enqueue_maintenance(&request(&info, 99, 9, MaintenanceActions::DATA_COMPACT, 0))
        .await?;
    let stale = claim_one(&client, "same-worker", &info, Duration::from_secs(30)).await?;
    assert!(
        client
            .record_maintenance_progress(&stale, &json!({"data_published": true}))
            .await?
    );

    // Model the lifecycle transaction that retires the prior partition epoch.
    // Production drop/restore must reset this row in its fenced publication;
    // only the database-wide fencing sequence survives the row's lifetime.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        assert!(validate_claim_in_transaction(&transaction, &stale).await?);
        assert_eq!(transaction.execute(
            "delete from maintenance_queue where table_id = $1 and partition_desc = $2",
            &[&stale.table_id, &stale.partition_desc],
        ).await?, 1);
        enqueue_in_transaction(
            &transaction,
            &request(&info, 0, 0, MaintenanceActions::INDEX_CATCHUP, 0),
        )
        .await?;
        transaction.commit().await?;
    }
    let current =
        claim_one(&client, "same-worker", &info, Duration::from_secs(30)).await?;
    assert!(current.lease_token > stale.lease_token);
    assert_eq!((current.source_version, current.index_epoch), (0, 0));
    assert!(current.progress["targets"].as_object().unwrap().is_empty());
    assert!(
        !client
            .heartbeat_maintenance(&stale, Duration::from_secs(30))
            .await?
    );
    assert!(!client.fail_maintenance(&stale, "prior lifetime").await?);
    assert!(
        !client
            .record_maintenance_progress(&stale, &json!({"stale": true}))
            .await?
    );
    assert!(!client.complete_maintenance(&stale).await?);
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        assert!(!validate_claim_in_transaction(&transaction, &stale).await?);
        transaction.rollback().await?;
    }
    assert!(client.complete_maintenance(&current).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn staging_registration_merges_current_receipts_and_fences_stale_claims()
-> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let parallel = MetaDataClient::from_env().await?;
    let info = create_table(&client, "staging").await?;
    client
        .enqueue_maintenance(&request(&info, 11, 6, MaintenanceActions::INDEX_CATCHUP, 0))
        .await?;
    let claim =
        claim_one(&client, "staging-worker", &info, Duration::from_secs(60)).await?;
    let target_key = claim.target_key();
    let opaque = json!({"data_published": true, "buckets": {"published": [7]}});
    assert!(client.record_maintenance_progress(&claim, &opaque).await?);
    // The immutable claim still has its original empty progress. Both parallel
    // registrations must merge the stored receipt, including each other's work.
    assert!(claim.target_progress().is_none());
    client
        .enqueue_maintenance(&request(&info, 12, 7, MaintenanceActions::RETRAIN, 1))
        .await?;
    let prefix = format!("{}/_vector_index/vec/0", info.table_path);
    let normalized = lakesoul_metadata::index_catalog::normalize_index_prefix(&prefix);
    let other_prefix = format!("{}/_vector_index/vec/1", info.table_path);
    let (first, second) = tokio::join!(
        client.register_index_staging(&claim, &prefix, "_builds/run-a"),
        parallel.register_index_staging(&claim, &other_prefix, "_builds/run-b"),
    );
    assert!(first?);
    assert!(second?);
    assert!(
        client
            .register_index_staging(&claim, &prefix, "_builds/run-a/")
            .await?
    );
    assert!(
        client
            .record_maintenance_progress(
                &claim,
                &json!({
                    "data_published": true,
                    "buckets": {"published": [7]},
                    "last_writer": "worker-b",
                })
            )
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .unwrap();
    let receipt = &status.progress["targets"][target_key.as_str()];
    assert_eq!(receipt["data_published"], opaque["data_published"]);
    assert_eq!(receipt["buckets"], opaque["buckets"]);
    assert_eq!(receipt["last_writer"], "worker-b");
    assert!(status.progress["targets"].get("v12:e7").is_none());
    let artifacts: Vec<StagedIndexArtifact> =
        serde_json::from_value(receipt["staging"].clone())?;
    assert_eq!(artifacts.len(), 2);
    assert!(artifacts.contains(&StagedIndexArtifact {
        index_prefix: normalized.clone(),
        relative_prefix: "_builds/run-a".into(),
        lease_token: claim.lease_token.to_string(),
    }));
    assert!(
        artifacts
            .iter()
            .all(|artifact| artifact.lease_token == claim.lease_token.to_string())
    );
    for invalid_prefix in [
        "/absolute",
        "_builds",
        "_builds/../outside",
        "_builds/a//b",
        "_builds/s3://bucket",
        "_builds/a\nb",
    ] {
        assert!(
            client
                .register_index_staging(&claim, &prefix, invalid_prefix)
                .await
                .is_err()
        );
    }
    let catalog = client.vector_index_catalog();
    assert_eq!(
        catalog
            .gc_shard(&normalized, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes,
        vec!["_builds/run-a".to_string()]
    );
    assert!(
        catalog
            .gc_shard(&format!("{normalized}-sibling"), Duration::ZERO, 1)
            .await?
            .protected_object_prefixes
            .is_empty()
    );

    expire_lease(&client, &claim).await?;
    assert!(
        !client
            .register_index_staging(&claim, &prefix, "_builds/expired")
            .await?
    );
    assert!(
        catalog
            .gc_shard(&normalized, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes
            .is_empty()
    );
    let retry =
        claim_one(&parallel, "staging-worker", &info, Duration::from_secs(60)).await?;
    assert!(retry.lease_token > claim.lease_token);
    assert!(
        !client
            .register_index_staging(&claim, &prefix, "_builds/fenced")
            .await?
    );
    // Durable old receipts do not regain protection under the reclaimed token.
    assert!(
        catalog
            .gc_shard(&normalized, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes
            .is_empty()
    );
    assert!(
        parallel
            .register_index_staging(&retry, &prefix, "_builds/retry")
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .unwrap();
    assert_eq!(status.progress["targets"][target_key.as_str()], *receipt);
    assert_eq!(
        status.progress["targets"][retry.target_key()]["staging"][0]["lease_token"],
        retry.lease_token.to_string()
    );
    assert_eq!(
        catalog
            .gc_shard(&normalized, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes,
        vec!["_builds/retry".to_string()]
    );
    assert!(parallel.complete_maintenance(&retry).await?);
    assert!(
        !parallel
            .register_index_staging(&retry, &prefix, "_builds/idle")
            .await?
    );
    assert!(
        catalog
            .gc_shard(&normalized, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes
            .is_empty()
    );
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn staging_gc_rejects_malformed_matching_descriptors() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "malformed_staging").await?;
    client
        .enqueue_maintenance(&request(&info, 1, 1, MaintenanceActions::INDEX_CATCHUP, 0))
        .await?;
    let claim =
        claim_one(&client, "staging-worker", &info, Duration::from_secs(60)).await?;
    let prefix = lakesoul_metadata::index_catalog::normalize_index_prefix(&format!(
        "{}/_vector_index/vec/0",
        info.table_path
    ));
    let catalog = client.vector_index_catalog();
    let pool = client.pooled_client();
    for malformed in [
        json!({"index_prefix": prefix, "relative_prefix": "../../outside", "lease_token": claim.lease_token.to_string()}),
        json!({"index_prefix": prefix, "relative_prefix": "_builds/x", "lease_token": claim.lease_token}),
        json!({"index_prefix": prefix, "relative_prefix": "_builds/x"}),
        json!({"index_prefix": prefix, "relative_prefix": "file:///outside", "lease_token": "9223372036854775808"}),
    ] {
        let receipt = json!({"staging": [malformed]});
        let guard = pool.lock().await;
        assert_eq!(
            guard
                .execute(
                    "update maintenance_queue set progress = jsonb_set(progress, ARRAY['targets', $3]::text[], $4::jsonb, true) \
                     where table_id = $1 and partition_desc = $2 and state = 'running' and lease_token = $5",
                    QueryType::RW,
                    &[&claim.table_id, &claim.partition_desc, &claim.target_key(), &receipt, &claim.lease_token],
                )
                .await?,
            1
        );
        drop(guard);
        assert!(catalog.gc_shard(&prefix, Duration::ZERO, 1).await.is_err());
    }
    // Other opaque fields and malformed descriptors for a different exact
    // prefix cannot grant protection or turn into an external protected path.
    let replacement = json!({
        "external_path": "file:///outside",
        "staging": [
            {"index_prefix": format!("{prefix}-other"), "relative_prefix": "../../outside", "lease_token": claim.lease_token.to_string()},
            "file:///outside",
            {"index_prefix": prefix, "relative_prefix": "_builds/stale", "lease_token": (claim.lease_token + 1).to_string()},
        ]
    });
    let pool = client.pooled_client();
    let guard = pool.lock().await;
    assert_eq!(
        guard
            .execute(
                "update maintenance_queue set progress = jsonb_set(progress, ARRAY['targets', $3]::text[], $4::jsonb, true) \
                 where table_id = $1 and partition_desc = $2 and state = 'running' and lease_token = $5",
                QueryType::RW,
                &[&claim.table_id, &claim.partition_desc, &claim.target_key(), &replacement, &claim.lease_token],
            )
            .await?,
        1
    );
    drop(guard);
    assert!(
        catalog
            .gc_shard(&prefix, Duration::ZERO, 1)
            .await?
            .protected_object_prefixes
            .is_empty()
    );
    assert!(client.complete_maintenance(&claim).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn backoff_reclaim_preserves_target_progress_and_dirty_receipts() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "progress").await?;
    client
        .enqueue_maintenance(&request(
            &info,
            11,
            6,
            MaintenanceActions::DATA_COMPACT | MaintenanceActions::INDEX_CATCHUP,
            0,
        ))
        .await?;
    let first = claim_one(&client, "worker-a", &info, Duration::from_secs(30)).await?;
    let receipt = json!({
        "data_published": true,
        "index_pending": true,
        "published_version": first.source_version,
    });

    // The transaction-level validator and progress writer are intended to be
    // composed with the worker's own metadata publication transaction.
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        assert!(validate_claim_in_transaction(&transaction, &first).await?);
        assert!(record_progress_in_transaction(&transaction, &first, &receipt).await?);
        transaction.commit().await?;
    }
    assert!(
        client
            .fail_maintenance(&first, "index catch-up interrupted")
            .await?
    );
    let target_key = first.target_key();
    let backoff = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("backoff row");
    assert_eq!(backoff.state, MaintenanceState::Backoff);
    assert!(backoff.next_run_at > backoff.updated_at);
    assert_eq!(backoff.progress["targets"][target_key.as_str()], receipt);

    make_retry_due(&client, &info).await?;
    let retry = claim_one(&client, "worker-b", &info, Duration::from_secs(30)).await?;
    assert_eq!(retry.target_progress(), Some(&receipt));
    let completed_receipt = json!({
        "data_published": true,
        "published_version": retry.source_version,
    });
    assert!(
        client
            .record_maintenance_progress(&retry, &completed_receipt)
            .await?
    );

    // A newer target arrives while retry is running. Completing the captured
    // target requeues work but preserves its opaque data-published receipt.
    client
        .enqueue_maintenance(&request(&info, 12, 7, MaintenanceActions::DATA_COMPACT, 1))
        .await?;
    assert!(client.complete_maintenance(&retry).await?);
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .expect("newer target remains queued");
    assert_eq!(status.state, MaintenanceState::Pending);
    assert_eq!(
        status.progress["targets"][target_key.as_str()],
        completed_receipt
    );

    let newer = claim_one(&client, "worker-c", &info, Duration::from_secs(30)).await?;
    assert_eq!(newer.source_version, 12);
    assert!(newer.target_progress().is_none());
    assert_eq!(
        newer.progress["targets"][target_key.as_str()],
        completed_receipt
    );
    assert!(client.complete_maintenance(&newer).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn gc_waits_for_uncommitted_heartbeat_before_deciding_expiry() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let renew = MetaDataClient::from_env().await?;
    let info = create_table(&client, "gc_renew_visibility").await?;
    client
        .enqueue_maintenance(&request(&info, 1, 0, MaintenanceActions::CONSOLIDATE, 0))
        .await?;
    let claim =
        claim_one(&client, "renew-worker", &info, Duration::from_secs(60)).await?;
    let prefix = format!("/tmp/{}/_vector_index/vec/-5/0", info.table_name);
    assert!(
        client
            .register_index_staging(&claim, &prefix, "_builds/renewing")
            .await?
    );
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"header",
            &[],
            lakesoul_metadata::index_catalog::CommitMode::Rebuild,
        )
        .await?;
    let pool = renew.pooled_client();
    let guard = pool.lock().await;
    guard.execute("update maintenance_queue set lease_until=clock_timestamp()+interval '150 milliseconds' where table_id=$1 and partition_desc=''", QueryType::RW, &[&info.table_id]).await?;
    let mut connection = guard.get(QueryType::RW).await?;
    let transaction = connection
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await?;
    let visibility = format!(
        "lakesoul:maintenance:lease:{}:{}:",
        info.table_id.len(),
        info.table_id
    );
    transaction
        .query_one(
            "select pg_advisory_xact_lock_shared(hashtextextended($1,73409521))",
            &[&visibility],
        )
        .await?;
    transaction.execute("update maintenance_queue set lease_until=clock_timestamp()+interval '60 seconds' where table_id=$1 and partition_desc=''", &[&info.table_id]).await?;
    tokio::time::sleep(Duration::from_millis(220)).await;
    let cleanup =
        catalog.with_gc_cleanup(&prefix, Duration::ZERO, 1, |plan| async move {
            Ok(plan.protected_object_prefixes)
        });
    tokio::pin!(cleanup);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut cleanup)
            .await
            .is_err(),
        "GC must wait for the pending renewal rather than use the old expired lease"
    );
    transaction.commit().await?;
    let protected = cleanup.await?;
    assert_eq!(protected, vec!["_builds/renewing".to_string()]);
    drop(connection);
    drop(guard);
    catalog.delete_shard(&prefix).await?;
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn action_scoped_claims_leave_data_work_pending() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "action_scope").await?;
    let indexes = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    client
        .enqueue_maintenance(&request(
            &info,
            3,
            2,
            indexes | MaintenanceActions::DATA_COMPACT,
            i32::MAX,
        ))
        .await?;
    // Scope the claim to this test's table: the shared contract database can
    // contain ready rows from concurrently running maintenance-queue tests.
    let claims = client
        .claim_maintenance_actions_for_table(
            "index-worker",
            &info.table_id,
            1,
            Duration::from_secs(60),
            indexes,
        )
        .await?;
    assert_eq!(claims.len(), 1);
    let claim = &claims[0];
    assert_eq!(claim.table_id, info.table_id);
    assert_eq!(claim.actions, indexes);
    assert!(client.complete_maintenance(claim).await?);
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .unwrap();
    assert_eq!(status.state, MaintenanceState::Pending);
    assert_eq!(status.requested_actions, MaintenanceActions::DATA_COMPACT);
    let data = claim_one(&client, "data-worker", &info, Duration::from_secs(60)).await?;
    assert_eq!(data.actions, MaintenanceActions::DATA_COMPACT);
    assert!(client.complete_maintenance(&data).await?);
    assert_eq!(
        client
            .maintenance_status(&info.table_id, "")
            .await?
            .unwrap()
            .state,
        MaintenanceState::Idle
    );
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn heartbeat_wait_does_not_hold_the_shared_client_mutex() -> Result<()> {
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let blocker = MetaDataClient::from_env().await?;
    let info = create_table(&client, "nonblocking_heartbeat").await?;
    client
        .enqueue_maintenance(&request(&info, 0, 0, MaintenanceActions::CONSOLIDATE, 0))
        .await?;
    let claim =
        claim_one(&client, "heartbeat-wait", &info, Duration::from_secs(60)).await?;
    let pool = blocker.pooled_client();
    let guard = pool.lock().await;
    let mut connection = guard.get(QueryType::RW).await?;
    let transaction = connection.transaction().await?;
    let key = format!(
        "lakesoul:maintenance:lease:{}:{}:",
        info.table_id.len(),
        info.table_id
    );
    transaction
        .query_one(
            "select pg_advisory_xact_lock(hashtextextended($1,73409521))",
            &[&key],
        )
        .await?;
    let heartbeat = client.heartbeat_maintenance(&claim, Duration::from_secs(60));
    tokio::pin!(heartbeat);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut heartbeat)
            .await
            .is_err()
    );
    let status = tokio::time::timeout(
        Duration::from_millis(150),
        client.maintenance_status(&info.table_id, ""),
    )
    .await
    .expect("heartbeat lock wait must not stall metadata reads on the same client")?;
    assert!(status.is_some());
    transaction.commit().await?;
    assert!(heartbeat.await?);
    drop(connection);
    drop(guard);
    assert!(client.complete_maintenance(&claim).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn vector_receipt_pruning_keeps_opaque_fields_and_current_artifacts() -> Result<()>
{
    let _serial = TEST_LOCK.lock().await;
    let client = MetaDataClient::from_env().await?;
    let info = create_table(&client, "bounded_progress").await?;
    client
        .enqueue_maintenance(&request(&info, 100, 0, MaintenanceActions::CONSOLIDATE, 0))
        .await?;
    let claim =
        claim_one(&client, "receipt-pruner", &info, Duration::from_secs(60)).await?;
    let prefix = format!("/tmp/{}/_vector_index/vec/-5/0", info.table_name);
    let mut targets = serde_json::Map::new();
    for version in 1..=100 {
        targets.insert(format!("v{version}:e0"),json!({"vector_catchup":{"published":1},"vector_consolidation":{"shards_consolidated":1},"staging":[{"index_prefix":prefix,"relative_prefix":format!("_builds/old-{version}"),"lease_token":(claim.lease_token+1).to_string()}]}));
    }
    targets.get_mut("v1:e0").unwrap()["opaque_data_stage"] = json!({"keep":"data owner"});
    targets.get_mut(&claim.target_key()).unwrap()["staging"] = json!([{"index_prefix":prefix,"relative_prefix":"_builds/current","lease_token":claim.lease_token.to_string()}]);
    let progress = json!({"operator":{"note":"preserved"},"targets":targets});
    {
        let pool = client.pooled_client();
        let guard = pool.lock().await;
        guard
            .execute(
                "update maintenance_queue set progress=$2 where table_id=$1",
                QueryType::RW,
                &[&info.table_id, &progress],
            )
            .await?;
    }
    assert!(client.prune_vector_maintenance_progress(&claim, 3).await?);
    let status = client
        .maintenance_status(&info.table_id, "")
        .await?
        .unwrap();
    let kept = status.progress["targets"].as_object().unwrap();
    assert_eq!(kept.len(), 4);
    assert_eq!(status.progress["operator"]["note"], "preserved");
    assert_eq!(kept["v1:e0"]["opaque_data_stage"]["keep"], "data owner");
    assert!(kept["v1:e0"].get("vector_catchup").is_none());
    assert_eq!(
        kept[&claim.target_key()]["staging"][0]["relative_prefix"],
        "_builds/current"
    );
    assert!(client.complete_maintenance(&claim).await?);
    assert!(!client.prune_vector_maintenance_progress(&claim, 3).await?);
    cleanup_table(&client, &info).await?;
    Ok(())
}
