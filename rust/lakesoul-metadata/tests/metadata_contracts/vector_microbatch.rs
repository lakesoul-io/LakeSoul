// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! UUID-scoped vector queue admission tests. The parent launches this binary
//! against its isolated migrated database; no global cleanup or services run.

use std::time::Duration;

use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceClaim, MaintenanceRequest, MaintenanceState,
    VectorMicrobatchEstimate, VectorMicrobatchPolicy, vector_microbatch_definition,
};
use lakesoul_metadata::{MetaDataClient, QueryType, Result};
use lakesoul_metadata_proto::entity::TableInfo;
use serde_json::{Value, json};

const PART: &str = "-5";
const ANCHOR: &str = "vector_microbatch_v1";

struct Fixture {
    client: MetaDataClient,
    info: TableInfo,
}

impl Fixture {
    async fn new() -> Result<Self> {
        let client = MetaDataClient::from_env().await?;
        let id = uuid::Uuid::new_v4();
        let info = TableInfo {
            table_id: format!("table_{id}"),
            table_name: format!("vector_microbatch_{}", id.simple()),
            table_namespace: "default".into(),
            table_path: format!("file:///tmp/lakesoul-vector-microbatch/{id}"),
            table_schema: "[]".into(),
            partitions: ";id".into(),
            properties: "{\"vector_index_epoch\":0}".into(),
            domain: "public".into(),
            ..Default::default()
        };
        client.create_table(info.clone()).await?;
        let info = client
            .get_table_info_by_table_id(&info.table_id)
            .await?
            .unwrap();
        let fixture = Self { client, info };
        fixture.frontier(0).await?;
        Ok(fixture)
    }

    // These tests exercise only admission metadata, not native publication.
    // Seed an isolated fixture frontier without claiming row-count provenance.
    async fn frontier(&self, version: i32) -> Result<()> {
        let pool = self.client.pooled_client().lock().await.clone();
        pool.execute(
            "insert into public.partition_info(table_id,partition_desc,version,commit_op,snapshot,expression) \
             values($1,$2,$3,'CompactionCommit',array[]::uuid[],'')",
            QueryType::RW, &[&self.info.table_id,&PART,&version],
        ).await?;
        Ok(())
    }

    fn request(
        &self,
        version: i32,
        epoch: i64,
        actions: MaintenanceActions,
    ) -> MaintenanceRequest {
        MaintenanceRequest::new(&self.info.table_id, PART, version, epoch, actions, 0)
            .unwrap()
    }

    async fn enqueue(&self, version: i32, actions: MaintenanceActions) -> Result<()> {
        self.client
            .enqueue_vector_microbatch(&self.request(version, 0, actions))
            .await
    }

    async fn estimate(
        &self,
        rows: Option<u64>,
        bytes: Option<u64>,
    ) -> Result<VectorMicrobatchEstimate> {
        let candidates = self
            .client
            .vector_microbatch_candidates(Some(&self.info.table_id), 8)
            .await?;
        assert_eq!(candidates.len(), 1);
        let candidate = &candidates[0];
        Ok(VectorMicrobatchEstimate {
            table_id: self.info.table_id.clone(),
            partition_desc: PART.into(),
            source_version: candidate.current_source_version.unwrap(),
            index_epoch: candidate.current_index_epoch.unwrap(),
            definition: candidate.definition.clone(),
            pending_rows: rows,
            pending_bytes: bytes,
        })
    }

    async fn anchor(&self) -> Result<Value> {
        Ok(self
            .client
            .maintenance_status(&self.info.table_id, PART)
            .await?
            .unwrap()
            .progress[ANCHOR]
            .clone())
    }

    async fn claim(
        &self,
        policy: &VectorMicrobatchPolicy,
        estimate: &[VectorMicrobatchEstimate],
    ) -> Result<lakesoul_metadata::maintenance::VectorMicrobatchClaimBatch> {
        self.client
            .claim_vector_microbatch(
                "microbatch-test",
                Some(&self.info.table_id),
                1,
                Duration::from_secs(30),
                policy,
                estimate,
            )
            .await
    }

    async fn finish(&self, claim: &MaintenanceClaim, advance: bool) -> Result<()> {
        assert!(
            self.client
                .complete_vector_microbatch_actions(claim, claim.actions, advance)
                .await?
        );
        Ok(())
    }

    async fn cleanup(self) -> Result<()> {
        self.client
            .delete_table_by_table_id_cascade(&self.info.table_id, &self.info.table_path)
            .await
    }
}

fn policy() -> VectorMicrobatchPolicy {
    VectorMicrobatchPolicy {
        min_rows: Some(100),
        min_bytes: Some(1000),
        max_wait: Duration::from_secs(60),
    }
}

#[test]
fn policy_and_definition_inputs_are_bounded() {
    let mut policy = policy();
    assert!(policy.validate().is_ok());
    policy.max_wait = Duration::from_nanos(1);
    assert!(policy.validate().is_err());
    policy.max_wait = Duration::from_secs(61);
    assert!(policy.validate().is_err());
    policy.max_wait = Duration::from_millis(1);
    policy.min_rows = Some(0);
    assert!(policy.validate().is_err());
    policy.min_rows = None;
    policy.min_bytes = None;
    assert!(policy.validate().is_ok());
    let mut info = TableInfo {
        properties: "{}".into(),
        ..Default::default()
    };
    assert!(vector_microbatch_definition(&info).is_ok());
    info.properties = "[]".into();
    assert!(vector_microbatch_definition(&info).is_err());
    info.properties = "not json".into();
    assert!(vector_microbatch_definition(&info).is_err());
    info.properties = "{}".into();
    info.table_schema_arrow_ipc = vec![0; 65_536];
    assert!(vector_microbatch_definition(&info).is_err());
}

#[tokio::test]
async fn rows_or_bytes_trigger_and_unknown_measurement_executes() -> Result<()> {
    for (rows, bytes) in [
        (Some(100), Some(1)),
        (Some(1), Some(1000)),
        (None, Some(1)),
        (Some(1), None),
    ] {
        let f = Fixture::new().await?;
        f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
        let candidate = f
            .client
            .vector_microbatch_candidates(Some(&f.info.table_id), 1)
            .await?
            .remove(0);
        let fresh = f
            .client
            .get_table_info_by_table_id(&f.info.table_id)
            .await?
            .unwrap();
        assert_eq!(candidate.definition, vector_microbatch_definition(&fresh)?);
        let estimate = f.estimate(rows, bytes).await?;
        let batch = f.claim(&policy(), &[estimate]).await?;
        assert_eq!(batch.waiting_count, 0);
        assert_eq!(batch.claims.len(), 1);
        assert_eq!(batch.claims[0].actions, MaintenanceActions::INDEX_CATCHUP);
        f.finish(&batch.claims[0], true).await?;
        assert!(f.anchor().await?.is_null());
        f.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn waiting_has_no_lease_and_time_trigger_requires_no_new_write() -> Result<()> {
    let f = Fixture::new().await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let first = f.claim(&policy(), std::slice::from_ref(&estimate)).await?;
    assert!(first.claims.is_empty());
    assert_eq!(first.waiting_count, 1);
    assert!(
        first
            .next_wake
            .is_some_and(|wait| wait <= Duration::from_secs(60))
    );
    let status = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    assert_eq!(status.state, MaintenanceState::Pending);
    assert!(status.lease_owner.is_none() && status.lease_until.is_none());
    assert_eq!(status.lease_token, 0);
    let pool = f.client.pooled_client().lock().await.clone();
    pool.execute(
        r#"update public.maintenance_queue set progress=jsonb_set(progress,
         '{vector_microbatch_v1,pending_since_db}',
         to_jsonb(to_char((clock_timestamp()-interval '61 seconds') at time zone 'UTC',
         'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')))
         where table_id=$1 and partition_desc=$2"#,
        QueryType::RW,
        &[&f.info.table_id, &PART],
    )
    .await?;
    let batch = f.claim(&policy(), &[estimate]).await?;
    assert_eq!(batch.claims.len(), 1);
    f.finish(&batch.claims[0], true).await?;
    f.cleanup().await
}

#[tokio::test]
async fn time_only_waits_but_definition_changes_execute_immediately() -> Result<()> {
    let f = Fixture::new().await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let policy = VectorMicrobatchPolicy {
        min_rows: None,
        min_bytes: None,
        max_wait: Duration::from_secs(60),
    };
    let waiting = f.claim(&policy, &[]).await?;
    assert_eq!(waiting.waiting_count, 1);
    assert!(waiting.claims.is_empty());
    let changed = json!({"vector_index_epoch":0,"definition_note":"new definition"});
    f.client
        .update_table_properties(&f.info.table_id, &changed.to_string())
        .await?;
    let claim = f.claim(&policy, &[]).await?.claims.remove(0);
    f.finish(&claim, true).await?;
    f.cleanup().await
}

#[tokio::test]
async fn oversized_definition_and_progress_use_immediate_safe_eligibility() -> Result<()>
{
    let f = Fixture::new().await?;
    let changed = json!({"vector_index_epoch":0,"large_note":"x".repeat(70_000)});
    f.client
        .update_table_properties(&f.info.table_id, &changed.to_string())
        .await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let candidate = f
        .client
        .vector_microbatch_candidates(Some(&f.info.table_id), 1)
        .await?
        .remove(0);
    assert!(candidate.definition.is_null());
    assert!(candidate.current_index_epoch.is_none());
    let claim = f.claim(&policy(), &[]).await?.claims.remove(0);
    f.finish(&claim, true).await?;
    f.client
        .update_table_properties(&f.info.table_id, &f.info.properties)
        .await?;
    f.frontier(1).await?;
    f.enqueue(1, MaintenanceActions::INDEX_CATCHUP).await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let pool = f.client.pooled_client().lock().await.clone();
    pool.execute(
        "update public.maintenance_queue set progress=progress||jsonb_build_object('large_note',repeat('x',262145)) where table_id=$1",
        QueryType::RW, &[&f.info.table_id],
    ).await?;
    let candidate = f
        .client
        .vector_microbatch_candidates(Some(&f.info.table_id), 1)
        .await?
        .remove(0);
    assert!(candidate.status.progress[ANCHOR].is_null());
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    f.finish(&claim, true).await?;
    f.cleanup().await
}

#[tokio::test]
async fn consolidation_can_run_while_catchup_waits_and_foreign_bits_survive() -> Result<()>
{
    let f = Fixture::new().await?;
    let both = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    f.enqueue(0, both).await?;
    // Generic foreign work is never captured by the new vector-only API.
    f.client
        .enqueue_maintenance(&f.request(
            0,
            0,
            MaintenanceActions::DATA_COMPACT | MaintenanceActions::RETRAIN,
        ))
        .await?;
    let anchor = f.anchor().await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let batch = f.claim(&policy(), &[estimate]).await?;
    assert_eq!(batch.waiting_count, 1);
    assert_eq!(batch.claims.len(), 1);
    let claim = &batch.claims[0];
    assert_eq!(claim.actions, MaintenanceActions::CONSOLIDATE);
    assert!(
        f.client
            .heartbeat_maintenance(claim, Duration::from_secs(30))
            .await?
    );
    assert_eq!(f.anchor().await?, anchor);
    f.finish(claim, false).await?;
    let status = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    assert_eq!(status.completed_source_version, -1);
    assert_eq!(
        status.requested_actions,
        MaintenanceActions::INDEX_CATCHUP
            | MaintenanceActions::DATA_COMPACT
            | MaintenanceActions::RETRAIN
    );
    assert_eq!(status.progress[ANCHOR], anchor);
    assert!(
        f.client
            .enqueue_vector_microbatch(&f.request(0, 0, MaintenanceActions::DATA_COMPACT))
            .await
            .is_err()
    );
    f.cleanup().await
}

#[tokio::test]
async fn oldest_age_survives_coalescing_restart_and_s_plus_one_completion() -> Result<()>
{
    let f = Fixture::new().await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let anchor = f.anchor().await?;
    assert!(anchor.is_object());
    let estimate = f.estimate(Some(100), Some(1)).await?;
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    for version in 1..=3 {
        f.frontier(version).await?;
        f.enqueue(version, MaintenanceActions::INDEX_CATCHUP)
            .await?;
        assert_eq!(
            f.anchor().await?,
            anchor,
            "continuous source advances retain oldest debt"
        );
    }
    f.finish(&claim, true).await?;
    let pending = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    assert_eq!(pending.completed_source_version, 0);
    assert_eq!(pending.desired_source_version, 3);
    assert_eq!(pending.requested_actions, MaintenanceActions::INDEX_CATCHUP);
    assert_eq!(pending.progress[ANCHOR], anchor);
    let restarted = MetaDataClient::from_env().await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let waiting = restarted
        .claim_vector_microbatch(
            "restarted",
            Some(&f.info.table_id),
            1,
            Duration::from_secs(30),
            &policy(),
            &[estimate],
        )
        .await?;
    assert_eq!(waiting.waiting_count, 1);
    assert!(waiting.claims.is_empty());
    // Generic claims retain their original immediate eligibility under ON.
    let current = restarted
        .claim_maintenance_actions_for_partition(
            "generic",
            &f.info.table_id,
            PART,
            Duration::from_secs(30),
            MaintenanceActions::INDEX_CATCHUP,
        )
        .await?
        .unwrap();
    assert!(
        !f.client
            .complete_vector_microbatch_actions(&claim, claim.actions, true)
            .await?
    );
    assert!(
        restarted
            .complete_vector_microbatch_actions(&current, current.actions, true)
            .await?
    );
    assert!(f.anchor().await?.is_null());
    f.frontier(4).await?;
    f.enqueue(4, MaintenanceActions::INDEX_CATCHUP).await?;
    let next = f.anchor().await?;
    assert_eq!(next["first_source_version"], 4);
    assert_ne!(next["pending_since_db"], anchor["pending_since_db"]);
    f.cleanup().await
}

#[tokio::test]
async fn vector_enqueue_preserves_backoff_and_expired_owner_is_fenced() -> Result<()> {
    let f = Fixture::new().await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let estimate = f.estimate(Some(100), Some(1)).await?;
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    let anchor = f.anchor().await?;
    assert!(
        f.client
            .fail_maintenance(&claim, "intentional retry")
            .await?
    );
    let failed = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    f.frontier(1).await?;
    f.enqueue(1, MaintenanceActions::INDEX_CATCHUP).await?;
    let still = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    assert_eq!(still.state, MaintenanceState::Backoff);
    assert_eq!(still.next_run_at, failed.next_run_at);
    assert_eq!(still.attempts, failed.attempts);
    assert_eq!(still.last_error, failed.last_error);
    assert_eq!(still.progress[ANCHOR], anchor);
    assert!(
        f.client
            .vector_microbatch_candidates(Some(&f.info.table_id), 1)
            .await?
            .is_empty()
    );
    let pool = f.client.pooled_client().lock().await.clone();
    pool.execute("update public.maintenance_queue set next_run_at=clock_timestamp() where table_id=$1",
        QueryType::RW,&[&f.info.table_id]).await?;
    let estimate = f.estimate(Some(100), Some(1)).await?;
    let new_claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    assert!(new_claim.lease_token > claim.lease_token);
    assert!(
        !f.client
            .complete_vector_microbatch_actions(&claim, claim.actions, true)
            .await?
    );
    f.finish(&new_claim, true).await?;
    f.cleanup().await
}

#[tokio::test]
async fn recreated_table_at_same_path_cannot_inherit_age_or_old_completion() -> Result<()>
{
    let old = Fixture::new().await?;
    old.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let estimate = old.estimate(Some(100), Some(1)).await?;
    let claim = old.claim(&policy(), &[estimate]).await?.claims.remove(0);
    let old_anchor = old.anchor().await?;
    old.client
        .delete_table_by_table_id_cascade(&old.info.table_id, &old.info.table_path)
        .await?;
    let mut info = old.info.clone();
    info.table_id = format!("table_{}", uuid::Uuid::new_v4());
    old.client.create_table(info.clone()).await?;
    let next = Fixture {
        client: MetaDataClient::from_env().await?,
        info,
    };
    next.frontier(0).await?;
    next.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    let anchor = next.anchor().await?;
    assert_ne!(anchor["table_id"], old_anchor["table_id"]);
    let estimate = next.estimate(Some(1), Some(1)).await?;
    let waiting = next.claim(&policy(), &[estimate]).await?;
    assert_eq!(waiting.waiting_count, 1);
    assert!(waiting.claims.is_empty());
    assert!(
        !old.client
            .complete_vector_microbatch_actions(&claim, claim.actions, true)
            .await?
    );
    assert_eq!(next.anchor().await?, anchor);
    next.cleanup().await
}

#[tokio::test]
async fn stale_unknown_epoch_and_malformed_anchors_execute_without_new_window()
-> Result<()> {
    let f = Fixture::new().await?;
    // A legacy pending row has no age proof: opt-in cannot restart its clock.
    f.client
        .enqueue_maintenance(&f.request(0, 0, MaintenanceActions::INDEX_CATCHUP))
        .await?;
    f.enqueue(0, MaintenanceActions::INDEX_CATCHUP).await?;
    assert!(f.anchor().await?.is_null());
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    f.finish(&claim, true).await?;
    f.frontier(1).await?;
    f.enqueue(1, MaintenanceActions::INDEX_CATCHUP).await?;
    let stale = f.estimate(Some(1), Some(1)).await?;
    f.frontier(2).await?;
    f.enqueue(2, MaintenanceActions::INDEX_CATCHUP).await?;
    assert_eq!(f.claim(&policy(), &[stale]).await?.claims.len(), 1);
    let active = f
        .client
        .maintenance_status(&f.info.table_id, PART)
        .await?
        .unwrap();
    let pool = f.client.pooled_client().lock().await.clone();
    pool.execute("update public.maintenance_queue set lease_until=clock_timestamp()-interval '1 second',progress=jsonb_set(progress,'{vector_microbatch_v1}','\"bad\"'::jsonb) where table_id=$1",
        QueryType::RW,&[&f.info.table_id]).await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    assert!(claim.lease_token > active.lease_token);
    f.finish(&claim, true).await?;
    f.frontier(3).await?;
    f.enqueue(3, MaintenanceActions::INDEX_CATCHUP).await?;
    let props = json!({"vector_index_epoch":1}).to_string();
    f.client
        .update_table_properties(&f.info.table_id, &props)
        .await?;
    f.client
        .enqueue_vector_microbatch(&f.request(3, 1, MaintenanceActions::INDEX_CATCHUP))
        .await?;
    let estimate = f.estimate(Some(1), Some(1)).await?;
    let claim = f.claim(&policy(), &[estimate]).await?.claims.remove(0);
    f.finish(&claim, true).await?;
    f.cleanup().await
}
