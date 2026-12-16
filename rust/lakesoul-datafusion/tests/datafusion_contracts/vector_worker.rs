// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Integration coverage for the durable vector-maintenance worker.
//!
//! Tests create UUID-scoped tables under temporary Vortex paths and never run
//! metadata-wide cleanup.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Float32Builder, Int64Array, ListBuilder, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config, vector_maintenance, vector_worker,
};
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::index_source::canonical_source_path;
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use rootcause::Report;

const DIM: usize = 8;
type Result<T> = std::result::Result<T, Report>;

fn require_send<T: Send>(future: T) -> T {
    future
}

fn vector_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "vec",
            DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
            true,
        ),
    ]))
}

fn vector_batch(ids: &[i64], revision: usize) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for id in ids {
        for dim in 0..DIM {
            let value = if revision == 0 && *id == 0 {
                0.0
            } else {
                1.0 + revision as f32 * 0.2 + *id as f32 * 0.01 + dim as f32 * 0.001
            };
            vectors.values().append_value(value);
        }
        vectors.append(true);
    }
    RecordBatch::try_new(
        vector_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap()
}

async fn create_balanced_table(
    ctx: &SessionContext,
    client: &MetaDataClientRef,
    root: &std::path::Path,
) -> Result<(
    String,
    lakesoul_metadata_proto::entity::TableInfo,
    LakeSoulTable,
)> {
    let table_name = format!("vector_worker_{}", uuid::Uuid::new_v4().simple());
    let table_ref = format!("\"lakesoul\".default.{table_name}");
    let config = serde_json::json!([{
        "column": "vec",
        "dim": DIM,
        "nlist": 4,
        "total_bits": 7,
        "metric": "L2",
        "rebuild_mode": "none",
        "gc_enabled": false,
    }])
    .to_string();
    let location = root.join(&table_name);
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE {table_ref} (id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[]) \
         STORED AS LAKESOUL LOCATION '{}' OPTIONS \
         ('vector_index_columns' '{config}', 'hashBucketNum' '1', \
          'file_format' 'vortex')",
        location.display(),
    ))
    .await?
    .collect()
    .await?;

    let info = client
        .get_table_info_by_table_name(&table_name, "default")
        .await?
        .expect("created table metadata");
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(client),
        info.clone(),
    )
    .await?;
    Ok((table_name, info, table))
}

async fn nearest_id(ctx: &SessionContext, table: &str) -> Result<i64> {
    ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
        .await?
        .collect()
        .await?;
    ctx.sql("SET lakesoul_vector_search.nprobe = 4")
        .await?
        .collect()
        .await?;
    let query = format!(
        "SELECT id FROM \"lakesoul\".default.{table} \
         ORDER BY array_distance(vec, ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 1"
    );
    let rows = ctx.sql(&query).await?.collect().await?;
    Ok(rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0))
}

fn assert_segments_within_budget(
    view: &lakesoul_metadata::index_catalog::IndexCommitView<
        lakesoul_metadata::index_catalog::VectorSegmentEntry,
    >,
) {
    let mut counts = HashMap::<u32, usize>::new();
    for segment in &view.segments {
        *counts.entry(segment.cluster_id).or_default() += 1;
    }
    assert!(counts.values().all(|count| *count <= 8), "{counts:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_reconciles_catches_up_consolidates_and_stays_idle_after_restart()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let (table_name, info, table) =
        create_balanced_table(&ctx, &client, root.path()).await?;
    let ids = (0..64).collect::<Vec<_>>();
    table.execute_upsert(vector_batch(&ids, 0)).await?;
    assert!(
        client
            .maintenance_status(&info.table_id, "-5")
            .await?
            .is_none(),
        "deferred native data writes have no vector queue trigger"
    );

    let pending = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let partition = &pending.partitions[0];
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            &partition.partition_desc,
            partition.version,
            0,
            MaintenanceActions::DATA_COMPACT
                | MaintenanceActions::RETRAIN
                | MaintenanceActions::INDEX_CATCHUP
                | MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;

    let owner = format!("vector-worker-test-{}", uuid::Uuid::new_v4().simple());
    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let first = require_send(vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        &owner,
        HashMap::new(),
        &config,
    ))
    .await?;
    assert_eq!(first.claimed, 1, "{first:?}");
    assert_eq!(first.completed, 1, "{first:?}");
    assert_eq!(first.catchup.rebuilt, 1, "{first:?}");
    let first_status = client
        .maintenance_status(&info.table_id, &partition.partition_desc)
        .await?
        .expect("durable maintenance status");
    assert!(
        first_status
            .requested_actions
            .contains(MaintenanceActions::DATA_COMPACT)
    );
    assert!(
        first_status
            .requested_actions
            .contains(MaintenanceActions::RETRAIN)
    );

    let initial_snapshot = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let initial_partition = &initial_snapshot.partitions[0];
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        &initial_partition.partition_desc,
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let initial = catalog.resolve(&prefix).await?.expect("worker-built index");
    let source = catalog.source_store().await;
    let initial_proof = source
        .lookup(initial.commit_id)
        .await?
        .expect("worker publication carries source proof");
    assert!(initial_proof.visibility_complete);
    assert_eq!(
        initial_proof.source_partition_version,
        initial_partition.version
    );
    let expected_files = initial_snapshot
        .data_files
        .iter()
        .filter(|file| file.partition_desc == initial_partition.partition_desc)
        .map(|file| canonical_source_path(&file.path))
        .collect::<lakesoul_metadata::Result<Vec<_>>>()?;
    assert_eq!(
        initial_proof
            .source_files
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>(),
        expected_files
    );
    assert_eq!(nearest_id(&ctx, &table_name).await?, 0);

    // Materialize enough verified deltas to cross the fixed consolidation
    // budget. This leaves the worker responsible for the encoded compaction.
    for revision in 1..=9 {
        table.execute_upsert(vector_batch(&ids, revision)).await?;
        let catchup = vector_maintenance::maintain_verified_vector_indexes(
            client.as_ref(),
            &info.table_id,
            &["id".to_string()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!(catchup.published, 1, "revision {revision}: {catchup:?}");
    }
    let before = catalog
        .resolve(&prefix)
        .await?
        .expect("delta-updated index");
    assert!(before.mutation_records >= 8, "{before:?}");
    let before_proof = source.lookup(before.commit_id).await?.unwrap();
    assert_eq!(before_proof.codebook_id, initial_proof.codebook_id);

    let latest = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let latest_partition = &latest.partitions[0];
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            &latest_partition.partition_desc,
            latest_partition.version,
            0,
            MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;
    let compacted = vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        &owner,
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(compacted.claimed, 1, "{compacted:?}");
    assert_eq!(compacted.completed, 1, "{compacted:?}");
    assert!(compacted.consolidated_shards > 0, "{compacted:?}");

    let after = catalog.resolve(&prefix).await?.expect("consolidated index");
    assert!(after.generation > before.generation);
    assert_eq!(after.header, before.header, "consolidation keeps codebook");
    assert_segments_within_budget(&after);
    let after_proof = source.lookup(after.commit_id).await?.unwrap();
    assert_eq!(after_proof.codebook_id, initial_proof.codebook_id);
    assert_eq!(
        after_proof.source_partition_version,
        latest_partition.version
    );

    let restart = vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        &owner,
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(restart.claimed, 0, "completed target must remain idle");
    assert_eq!(
        catalog.resolve(&prefix).await?.unwrap().commit_id,
        after.commit_id
    );

    // A true shutdown watch returns before starting a pass; the library does
    // not create or auto-start a service on import.
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(true);
    let stopped = require_send(vector_worker::run_vector_maintenance_worker(
        Arc::clone(&client),
        &owner,
        HashMap::new(),
        config,
        Some(shutdown_rx),
    ))
    .await?;
    assert_eq!(stopped, vector_worker::VectorWorkerReport::default());

    client.drop_table(&table_name, "default").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_claim_cannot_publish_vector_catchup() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let (table_name, info, table) =
        create_balanced_table(&ctx, &client, root.path()).await?;
    let ids = (0..32).collect::<Vec<_>>();
    table.execute_upsert(vector_batch(&ids, 0)).await?;
    let pending = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let initial_partition = &pending.partitions[0];
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            &initial_partition.partition_desc,
            initial_partition.version,
            0,
            MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;
    let owner = format!("vector-stale-test-{}", uuid::Uuid::new_v4().simple());
    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let built = vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        &owner,
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(built.completed, 1, "{built:?}");

    table.execute_upsert(vector_batch(&[0], 1)).await?;
    let current = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let partition = &current.partitions[0];
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            &partition.partition_desc,
            partition.version,
            0,
            MaintenanceActions::INDEX_CATCHUP,
            i32::MAX,
        )?)
        .await?;
    let stale = client
        .claim_maintenance_for_partition(
            &format!("{owner}-stale"),
            &info.table_id,
            &partition.partition_desc,
            Duration::from_secs(1),
        )
        .await?
        .expect("pending catch-up claim");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let fresh = client
        .claim_maintenance_for_partition(
            &format!("{owner}-fresh"),
            &info.table_id,
            &partition.partition_desc,
            Duration::from_secs(30),
        )
        .await?
        .expect("expired claim reclaimed with a new fence");
    assert_ne!(stale.lease_token, fresh.lease_token);

    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        &partition.partition_desc,
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let before = catalog.resolve(&prefix).await?.unwrap();
    let error = vector_maintenance::maintain_claimed_vector_indexes(
        client.as_ref(),
        &stale,
        &["id".to_string()],
        &HashMap::new(),
    )
    .await
    .expect_err("stale lease must fail before publishing its delta");
    assert!(error.to_string().contains("claim"), "{error}");
    assert_eq!(
        catalog.resolve(&prefix).await?.unwrap().commit_id,
        before.commit_id
    );
    assert!(!client.complete_maintenance(&stale).await?);

    vector_maintenance::maintain_claimed_vector_indexes(
        client.as_ref(),
        &fresh,
        &["id".to_string()],
        &HashMap::new(),
    )
    .await?;
    assert!(client.complete_maintenance(&fresh).await?);
    client.drop_table(&table_name, "default").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_loop_reports_physical_gc_deferral_and_preserves_native_files()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let (_, mut info, table) = create_balanced_table(&ctx, &client, root.path()).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    let mut columns: serde_json::Value = match properties["vector_index_columns"].as_str()
    {
        Some(encoded) => serde_json::from_str(encoded)?,
        None => properties["vector_index_columns"].clone(),
    };
    columns[0]["gc_enabled"] = serde_json::json!(true);
    columns[0]["gc_grace_seconds"] = serde_json::json!(0);
    properties["vector_index_columns"] = serde_json::json!(columns.to_string());
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    table
        .execute_upsert(vector_batch(&(0..64).collect::<Vec<_>>(), 0))
        .await?;
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    std::fs::create_dir_all(&prefix)?;
    let orphan = std::path::Path::new(&prefix).join("cluster_9999_v9999_orphan.seg");
    std::fs::write(&orphan, b"failed staged output")?;
    let native_before = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let native_bytes = native_before
        .data_files
        .iter()
        .map(|file| {
            let path = canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(path)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        poll_interval_seconds: 1,
        ..Default::default()
    };
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(vector_worker::run_vector_maintenance_worker(
        client.clone(),
        "daemon-gc-test",
        HashMap::new(),
        config,
        Some(shutdown),
    ));
    let source = client.vector_index_catalog().source_store().await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if source
                .head_token(&prefix)
                .await?
                .is_some_and(|head| head.table_guard_current)
            {
                break Ok::<(), Report>(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the independent worker must still publish a verified vector head")?;
    // Let the daemon finish its metadata-only GC preflight and enter its next
    // poll. This interval follows the observed publication, not build timing.
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.send(true).unwrap();
    let report = worker.await??;
    assert!(report.catchup.published >= 1, "{report:?}");
    assert_eq!(report.garbage.objects_deleted, 0);
    assert_eq!(report.garbage.objects_scanned, 0);
    assert!(report.garbage.shards_deferred > 0, "{report:?}");
    assert!(report.garbage.deferred_native_lock_protocol);
    assert_eq!(std::fs::read(&orphan)?, b"failed staged output");
    let native_after = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    assert_eq!(native_after.partitions, native_before.partitions);
    assert_eq!(native_after.data_files, native_before.data_files);
    for (path, bytes) in native_bytes {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    assert!(
        client
            .vector_index_catalog()
            .source_store()
            .await
            .head_token(&prefix)
            .await?
            .unwrap()
            .table_guard_current
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_vector_catchup_does_not_wait_for_an_owned_partition() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let (name, info, table) = create_balanced_table(&ctx, &client, root.path()).await?;
    table
        .execute_upsert(vector_batch(&(0..64).collect::<Vec<_>>(), 0))
        .await?;
    let keys = vec!["id".to_owned()];
    let options = HashMap::new();
    let skipped = vector_maintenance::maintain_verified_vector_partitions(
        &client,
        &info.table_id,
        &keys,
        &options,
        &["other-partition".into()],
    )
    .await?;
    assert_eq!(skipped.published, 0);
    assert!(
        client
            .maintenance_status(&info.table_id, "-5")
            .await?
            .is_none()
    );
    let snapshot = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let version = snapshot.partitions[0].version;
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &info.table_id,
            "-5",
            version,
            0,
            MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE,
            0,
        )?)
        .await?;
    let claim = client
        .claim_maintenance_actions_for_partition(
            "owned-vector-test",
            &info.table_id,
            "-5",
            Duration::from_secs(30),
            MaintenanceActions::INDEX_CATCHUP,
        )
        .await?
        .unwrap();
    let report = tokio::time::timeout(
        Duration::from_millis(500),
        vector_maintenance::maintain_verified_vector_partitions(
            &client,
            &info.table_id,
            &keys,
            &options,
            &["-5".into()],
        ),
    )
    .await
    .expect(
        "a scoped vector catch-up must not wait five seconds for a background lease",
    )?;
    assert_eq!(report.published, 0);
    assert_eq!(report.noop, 1);
    let status = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(status.lease_token, claim.lease_token);
    assert_eq!(status.lease_owner.as_deref(), Some("owned-vector-test"));
    vector_maintenance::maintain_claimed_vector_indexes(&client, &claim, &keys, &options)
        .await?;
    assert!(client.complete_maintenance(&claim).await?);
    assert_eq!(nearest_id(&ctx, &name).await?, 0);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn microbatch_waits_without_a_lease_and_does_not_block_consolidation() -> Result<()>
{
    use lakesoul_metadata::maintenance::{MaintenanceState, VectorMicrobatchPolicy};

    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let (name, info, table) = create_balanced_table(&ctx, &client, root.path()).await?;
    let ids = (0..64).collect::<Vec<_>>();
    table.execute_upsert(vector_batch(&ids, 0)).await?;
    let off = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    assert!(off.microbatch.is_none());
    let initial = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "microbatch-off-base",
        HashMap::new(),
        &off,
    )
    .await?;
    assert_eq!(initial.failed, 0, "{initial:?}");
    assert_eq!(initial.catchup.rebuilt, 1);
    assert_eq!(initial.microbatch_waiting, 0);
    assert_eq!(initial.microbatch_next_wake, None);
    let baseline = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert!(baseline.progress.get("vector_microbatch_v1").is_none());

    table.execute_upsert(vector_batch(&ids, 1)).await?;
    let native = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let version = native.partitions[0].version;
    let native_bytes = native
        .data_files
        .iter()
        .map(|file| {
            let path = canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(path)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let on = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        bounded_consolidation: true,
        microbatch: Some(VectorMicrobatchPolicy {
            min_rows: None,
            min_bytes: None,
            max_wait: Duration::from_secs(60),
        }),
        ..Default::default()
    };
    let conso = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "microbatch-conso-while-waiting",
        HashMap::new(),
        &on,
    )
    .await?;
    assert_eq!(conso.failed, 0, "{conso:?}");
    assert_eq!(conso.claimed, 1, "CONSOLIDATE remains eligible: {conso:?}");
    assert_eq!(conso.microbatch_waiting, 1);
    assert_eq!(conso.catchup, Default::default());
    let waiting = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "microbatch-waiting",
        HashMap::new(),
        &on,
    )
    .await?;
    assert_eq!(waiting.claimed, 0, "{waiting:?}");
    assert_eq!(waiting.microbatch_waiting, 1);
    assert!(
        waiting
            .microbatch_next_wake
            .is_some_and(|wait| !wait.is_zero())
    );
    let pending = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(pending.state, MaintenanceState::Pending);
    assert_eq!(pending.requested_actions, MaintenanceActions::INDEX_CATCHUP);
    assert_eq!(
        pending.completed_source_version,
        baseline.completed_source_version
    );
    assert_eq!(
        pending.completed_index_epoch,
        baseline.completed_index_epoch
    );
    assert!(pending.lease_owner.is_none());
    assert!(pending.lease_until.is_none());
    assert!(pending.progress["vector_microbatch_v1"].is_object());

    // Age only this test's vector-owned anchor. No sleeps or native metadata
    // changes are needed to exercise the maximum-wait eligibility branch.
    let pool = client.pooled_client().lock().await.clone();
    assert_eq!(
        pool.execute(
            r#"update public.maintenance_queue set progress = jsonb_set(
                progress, '{vector_microbatch_v1,pending_since_db}',
                to_jsonb(to_char((clock_timestamp() - interval '61 seconds')
                    at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')))
                where table_id = $1 and partition_desc = '-5'"#,
            lakesoul_metadata::QueryType::RW,
            &[&info.table_id],
        )
        .await?,
        1
    );
    let caught = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "microbatch-max-wait",
        HashMap::new(),
        &on,
    )
    .await?;
    assert_eq!(caught.failed, 0, "{caught:?}");
    assert_eq!(caught.catchup.published, 1);
    let caught_status = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(caught_status.completed_source_version, version);
    assert_eq!(
        caught_status.requested_actions,
        MaintenanceActions::CONSOLIDATE
    );
    assert!(caught_status.progress.get("vector_microbatch_v1").is_none());
    let debt = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "microbatch-drain-conso",
        HashMap::new(),
        &on,
    )
    .await?;
    assert_eq!(debt.failed, 0, "{debt:?}");
    assert_eq!(debt.microbatch_waiting, 0);
    assert_eq!(debt.catchup, Default::default());
    let idle = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(idle.state, MaintenanceState::Idle);
    assert_eq!(idle.requested_actions.bits(), 0);
    let stable = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    assert_eq!(stable.table_info, native.table_info);
    assert_eq!(stable.partitions, native.partitions);
    assert_eq!(stable.data_files, native.data_files);
    for (path, bytes) in native_bytes {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    assert_eq!(nearest_id(&ctx, &name).await?, 0);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_worker_reconciles_a_stale_guard_without_native_hooks() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let (_, info, table) = create_balanced_table(&ctx, &client, root.path()).await?;
    table
        .execute_upsert(vector_batch(&(0..64).collect::<Vec<_>>(), 0))
        .await?;
    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let first = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "guard-before",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(first.completed, 1);
    assert_eq!(first.failed, 0);
    let before = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let version = before.partitions[0].version;
    let mut props: serde_json::Value =
        serde_json::from_str(&before.table_info.properties)?;
    props["vector_maintenance_note"] =
        serde_json::json!("guard revision without a data commit");
    client
        .update_table_properties(&info.table_id, &props.to_string())
        .await?;
    let idle = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(
        idle.requested_actions.bits(),
        0,
        "native table metadata updates do not mutate vector queue state"
    );
    let repaired = vector_worker::run_vector_maintenance_once(
        client.clone(),
        "guard-after",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(repaired.reconciled, 1);
    assert_eq!(repaired.completed, 1);
    assert_eq!(repaired.failed, 0);
    let after = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    assert_eq!(after.partitions[0].version, version);
    assert_eq!(
        after.data_files, before.data_files,
        "vector repair never rewrites native data files"
    );
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    assert!(
        client
            .vector_index_catalog()
            .source_store()
            .await
            .head_token(&prefix)
            .await?
            .unwrap()
            .table_guard_current
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

fn cdc_worker_batch(ids: &[i64], overrides: &[(i64, f32)], op: &str) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for id in ids {
        let constant = overrides
            .iter()
            .find(|(overridden, _)| overridden == id)
            .map(|(_, value)| *value);
        for dim in 0..DIM {
            let value =
                constant.unwrap_or_else(|| 1.0 + *id as f32 * 0.01 + dim as f32 * 0.001);
            vectors.values().append_value(value);
        }
        vectors.append(true);
    }
    let mut fields = vector_schema().fields().iter().cloned().collect::<Vec<_>>();
    fields.push(Arc::new(Field::new("op", DataType::Utf8, true)));
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(vectors.finish()),
            Arc::new(StringArray::from(vec![op; ids.len()])),
        ],
    )
    .unwrap()
}

/// CDC tables are maintained automatically: the worker builds a CDC-complete
/// proof, masks deletes, and follows updates and reinserts across deltas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_maintains_cdc_table_updates_deletes_and_reinserts() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let table_name = format!("vector_cdc_worker_{}", uuid::Uuid::new_v4().simple());
    let config = serde_json::json!([{
        "column": "vec",
        "dim": DIM,
        "nlist": 4,
        "total_bits": 7,
        "metric": "L2",
        "rebuild_mode": "none",
        "gc_enabled": false,
    }])
    .to_string();
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table_name} \
         (id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[], op VARCHAR) \
         STORED AS LAKESOUL LOCATION '{}' OPTIONS \
         ('vector_index_columns' '{config}', 'hashBucketNum' '1', \
          'file_format' 'vortex', 'use_cdc' 'true', 'cdc_column' 'op')",
        root.path().join(&table_name).display(),
    ))
    .await?
    .collect()
    .await?;
    let info = client
        .get_table_info_by_table_name(&table_name, "default")
        .await?
        .expect("created CDC table");
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let ids = (0..64).collect::<Vec<_>>();
    table
        .execute_upsert(cdc_worker_batch(&ids, &[(0, 0.0)], "insert"))
        .await?;

    let config_worker = vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let first = vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        "cdc-worker-first",
        HashMap::new(),
        &config_worker,
    )
    .await?;
    assert_eq!(first.failed, 0);
    assert!(first.catchup.published > 0, "first CDC build: {first:?}");
    assert_eq!(nearest_id(&ctx, &table_name).await?, 0);

    // Update 63 to the query point, delete 0 and 2, then reinsert 2.
    table
        .execute_upsert(cdc_worker_batch(&[63], &[(63, 0.0)], "update"))
        .await?;
    table
        .execute_upsert(cdc_worker_batch(&[0, 2], &[], "delete"))
        .await?;
    table
        .execute_upsert(cdc_worker_batch(&[2], &[(2, 0.1)], "insert"))
        .await?;
    let second = vector_worker::run_vector_maintenance_once(
        Arc::clone(&client),
        "cdc-worker-second",
        HashMap::new(),
        &config_worker,
    )
    .await?;
    assert_eq!(second.failed, 0);
    assert!(
        second.catchup.published > 0,
        "incremental CDC update: {second:?}"
    );

    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let view = catalog.resolve(&prefix).await?.expect("CDC index commit");
    let proof = catalog
        .source_store()
        .await
        .lookup(view.commit_id)
        .await?
        .expect("CDC proof");
    assert!(proof.visibility_complete && proof.cdc_visibility_complete);
    assert!(view.mutation_head.is_some());
    assert_eq!(nearest_id(&ctx, &table_name).await?, 63);
    let count = ctx
        .sql(&format!(
            "SELECT COUNT(*) FROM \"lakesoul\".default.{table_name}"
        ))
        .await?
        .collect()
        .await?;
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        63,
        "deleted CDC rows must be masked while reinserted rows remain visible"
    );
    let rows = ctx
        .sql(&format!(
            "SELECT id FROM \"lakesoul\".default.{table_name} WHERE id IN (0, 2)"
        ))
        .await?
        .collect()
        .await?;
    let ids: Vec<i64> = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, vec![2], "deleted id 0 absent, reinserted id 2 present");

    // A payload projection still takes the CDC-aware candidate path and never
    // exposes a tombstone row.
    ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
        .await?
        .collect()
        .await?;
    ctx.sql("SET lakesoul_vector_search.nprobe = 4")
        .await?
        .collect()
        .await?;
    let rows = ctx
        .sql(&format!(
            "SELECT id, op FROM \"lakesoul\".default.{table_name} \
             ORDER BY array_distance(vec, ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 5"
        ))
        .await?
        .collect()
        .await?;
    let projected: Vec<(i64, String)> = rows
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ops = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (ids.value(row), ops.value(row).to_string()))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(projected.len(), 5);
    assert!(
        projected.iter().all(|(_, op)| op != "delete"),
        "CDC payload query returned tombstones: {projected:?}"
    );
    assert!(
        projected.iter().any(|(id, _)| *id == 63),
        "updated CDC row missing from payload query: {projected:?}"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}
