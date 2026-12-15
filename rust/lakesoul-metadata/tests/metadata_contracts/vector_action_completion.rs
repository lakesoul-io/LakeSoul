// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL integration tests for vector-only maintenance completion.

use std::time::Duration;

use lakesoul_metadata::error::Result;
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceClaim, MaintenanceRequest, MaintenanceState,
};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClient, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;

fn table_info() -> TableInfo {
    let name = format!("vector_action_completion_{}", uuid::Uuid::new_v4().simple());
    TableInfo {
        table_id: format!("table_{}", uuid::Uuid::new_v4()),
        table_path: format!("file:///tmp/lakesoul-vector-action-tests/{name}"),
        table_name: name,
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

async fn setup(client: &MetaDataClient, label: &str) -> Result<TableInfo> {
    let info = table_info();
    client.create_table(info.clone()).await?;
    let requested = match label {
        "consolidate" => MaintenanceActions::CONSOLIDATE,
        "mixed" => {
            MaintenanceActions::DATA_COMPACT
                | MaintenanceActions::INDEX_CATCHUP
                | MaintenanceActions::CONSOLIDATE
                | MaintenanceActions::RETRAIN
        }
        "catchup" => MaintenanceActions::INDEX_CATCHUP,
        _ => unreachable!(),
    };
    client
        .enqueue_maintenance(
            &MaintenanceRequest::new(&info.table_id, "p", 8, 12, requested, 0).unwrap(),
        )
        .await?;
    Ok(info)
}

async fn claim_vector(
    client: &MetaDataClient,
    info: &TableInfo,
    actions: MaintenanceActions,
) -> Result<MaintenanceClaim> {
    Ok(client
        .claim_maintenance_actions_for_partition(
            "vector-worker",
            &info.table_id,
            "p",
            Duration::from_secs(60),
            actions,
        )
        .await?
        .expect("vector work should be claimable"))
}

async fn cleanup(client: &MetaDataClient, info: &TableInfo) -> Result<()> {
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
}

#[tokio::test]
async fn consolidation_completion_does_not_advance_source_watermarks() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "consolidate").await?;
    let claim = claim_vector(&client, &info, MaintenanceActions::CONSOLIDATE).await?;
    assert_eq!(claim.actions, MaintenanceActions::CONSOLIDATE);

    assert!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("completed queue row");
    assert_eq!(status.requested_actions, MaintenanceActions::default());
    assert_eq!(status.state, MaintenanceState::Pending);
    assert!(status.lease_owner.is_none());
    assert_eq!(status.desired_source_version, 8);
    assert_eq!(status.desired_index_epoch, 12);
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(status.completed_index_epoch, -1);
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn partial_mixed_claim_clears_only_completed_vector_bit() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "mixed").await?;
    let vector_bits = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    let claim = claim_vector(&client, &info, vector_bits).await?;
    assert_eq!(claim.actions, vector_bits);

    assert!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("uncompleted actions remain queued");
    assert_eq!(
        status.requested_actions,
        MaintenanceActions::DATA_COMPACT
            | MaintenanceActions::INDEX_CATCHUP
            | MaintenanceActions::RETRAIN
    );
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(status.completed_index_epoch, -1);
    assert_eq!(status.state, MaintenanceState::Pending);
    assert!(status.lease_owner.is_none());
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn zero_action_completion_yields_pending_without_failure() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "mixed").await?;
    let captured = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    let claim = claim_vector(&client, &info, captured).await?;

    assert!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::default(), false)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("yielded work remains queued");
    assert_eq!(
        status.requested_actions,
        MaintenanceActions::from_bits(0b1111).unwrap()
    );
    assert_eq!(status.state, MaintenanceState::Pending);
    assert_eq!(status.attempts, 0);
    assert!(status.last_error.is_none());
    assert!(status.lease_owner.is_none());
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(status.completed_index_epoch, -1);
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn newer_enqueue_preserves_all_claimed_vector_work_and_watermarks() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "consolidate").await?;
    // Start with both vector bits at the same captured target.
    client
        .enqueue_maintenance(
            &MaintenanceRequest::new(
                &info.table_id,
                "p",
                8,
                12,
                MaintenanceActions::INDEX_CATCHUP,
                0,
            )
            .unwrap(),
        )
        .await?;
    let captured = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    let claim = claim_vector(&client, &info, captured).await?;
    client
        .enqueue_maintenance(
            &MaintenanceRequest::new(
                &info.table_id,
                "p",
                9,
                14,
                MaintenanceActions::CONSOLIDATE,
                0,
            )
            .unwrap(),
        )
        .await?;

    assert!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("newer target remains queued");
    assert_eq!(status.desired_source_version, 9);
    assert_eq!(status.desired_index_epoch, 14);
    assert_eq!(status.requested_actions, captured);
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(status.completed_index_epoch, -1);
    assert_eq!(status.state, MaintenanceState::Pending);
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn completion_rejects_nonvector_uncaptured_and_unsafe_watermark_masks() -> Result<()>
{
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "catchup").await?;
    let claim = claim_vector(&client, &info, MaintenanceActions::INDEX_CATCHUP).await?;
    for invalid in [
        MaintenanceActions::DATA_COMPACT,
        MaintenanceActions::RETRAIN,
        MaintenanceActions::CONSOLIDATE,
    ] {
        assert!(matches!(
            client.complete_vector_actions(&claim, invalid, false).await,
            Err(LakeSoulMetaDataError::Internal(_))
        ));
    }
    assert!(matches!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::default(), true)
            .await,
        Err(LakeSoulMetaDataError::Internal(_))
    ));
    assert!(
        client
            .complete_vector_actions(&claim, MaintenanceActions::INDEX_CATCHUP, true)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("completed catchup row");
    assert_eq!(status.completed_source_version, claim.source_version);
    assert_eq!(status.completed_index_epoch, claim.index_epoch);
    assert_eq!(status.state, MaintenanceState::Idle);
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn expired_vector_claim_cannot_complete() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "catchup").await?;
    let claim = claim_vector(&client, &info, MaintenanceActions::INDEX_CATCHUP).await?;
    let pool = client.pooled_client();
    let pool = pool.lock().await.clone();
    let changed = pool
        .execute(
            "update maintenance_queue set lease_until = clock_timestamp() - interval '1 second' \
             where table_id = $1 and partition_desc = $2 and lease_owner = $3 and lease_token = $4",
            QueryType::RW,
            &[&claim.table_id, &claim.partition_desc, &claim.owner, &claim.lease_token],
        )
        .await?;
    assert_eq!(changed, 1);
    assert!(
        !client
            .complete_vector_actions(&claim, MaintenanceActions::INDEX_CATCHUP, true)
            .await?
    );
    let status = client
        .maintenance_status(&info.table_id, "p")
        .await?
        .expect("expired claim remains for reclaim");
    assert_eq!(status.state, MaintenanceState::Running);
    assert_eq!(status.requested_actions, MaintenanceActions::INDEX_CATCHUP);
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(status.completed_index_epoch, -1);
    cleanup(&client, &info).await?;
    Ok(())
}

#[tokio::test]
async fn read_only_watermark_view_reports_queue_without_mutating_it() -> Result<()> {
    let client = MetaDataClient::from_env().await?;
    let info = setup(&client, "mixed").await?;
    let before = client
        .vector_maintenance_watermarks(Some(&info.table_id))
        .await?;
    let after = client
        .vector_maintenance_watermarks(Some(&info.table_id))
        .await?;
    // `age_ms` is derived from the wall clock, so compare everything else.
    let strip_age = |mut value: serde_json::Value| {
        for entry in value["entries"].as_array_mut().expect("entries array") {
            entry["age_ms"] = serde_json::json!(0);
        }
        value
    };
    assert_eq!(
        strip_age(before.clone()),
        strip_age(after),
        "watermark reads must not mutate the queue"
    );
    assert_eq!(before["tables"], 1);
    assert_eq!(before["rows"], 1);
    assert_eq!(before["pending"], 1);
    let entry = &before["entries"][0];
    assert_eq!(entry["table_id"], info.table_id.as_str());
    assert_eq!(entry["partition"], "p");
    assert_eq!(entry["desired_source_version"], 8);
    assert_eq!(entry["completed_source_version"], -1);
    assert_eq!(entry["pending_versions"], 9);
    assert_eq!(entry["state"], "pending");
    assert_eq!(
        entry["requested_actions"].as_i64(),
        Some(
            MaintenanceActions::DATA_COMPACT.bits() as i64
                | MaintenanceActions::INDEX_CATCHUP.bits() as i64
                | MaintenanceActions::CONSOLIDATE.bits() as i64
                | MaintenanceActions::RETRAIN.bits() as i64
        )
    );

    let missing = client
        .vector_maintenance_watermarks(Some("table_missing"))
        .await?;
    assert_eq!(missing["rows"], 0);
    assert_eq!(missing["pending"], 0);
    let all = client.vector_maintenance_watermarks(None).await?;
    assert!(
        all["entries"]
            .as_array()
            .expect("entries array")
            .iter()
            .any(|entry| entry["table_id"] == info.table_id.as_str()),
        "unfiltered view must include the table"
    );
    cleanup(&client, &info).await?;
    Ok(())
}
