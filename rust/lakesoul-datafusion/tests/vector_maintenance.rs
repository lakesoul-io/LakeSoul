// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Native verified vector maintenance against an isolated metadata database.
//!
//! This binary intentionally creates UUID-named tables under a temporary
//! directory and never runs global metadata cleanup.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Float32Builder, Int64Array, ListBuilder, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config,
};
use lakesoul_io::config::{LakeSoulIOConfigBuilder, OPTION_KEY_HASH_BUCKET_ID};
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_metadata::index_source::{
    IndexSourceSnapshot, IndexSourceStore, canonical_source_path,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_vector::rabitq::mutation::load_state;
use lakesoul_vector::rabitq::segment::IndexStore;
use rootcause::Report;

type Result<T> = std::result::Result<T, Report>;
use lakesoul_datafusion::vector_maintenance;

const DIM: usize = 8;

fn verified_query_count(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> usize {
    let here = plan
        .metrics()
        .map(|metrics| {
            metrics
                .iter()
                .filter(|metric| metric.value().name() == "verified_source_index_only")
                .map(|metric| metric.value().as_usize())
                .sum::<usize>()
        })
        .unwrap_or(0);
    here + plan
        .children()
        .iter()
        .map(|child| verified_query_count(child.as_ref()))
        .sum::<usize>()
}

async fn nearest_id(
    ctx: &SessionContext,
    table: &str,
    expect_verified: bool,
) -> Result<i64> {
    ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
        .await?
        .collect()
        .await?;
    ctx.sql("SET lakesoul_vector_search.nprobe = 4")
        .await?
        .collect()
        .await?;
    let query = format!(
        r#"SELECT id FROM "lakesoul".default.{table} ORDER BY array_distance(vec, ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 1"#
    );
    let plan = ctx.sql(&query).await?.create_physical_plan().await?;
    let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?;
    assert_eq!(
        verified_query_count(plan.as_ref()) > 0,
        expect_verified,
        "{plan:?}"
    );
    Ok(rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0))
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

fn batch(ids: &[i64], updated: bool) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for id in ids {
        for dim in 0..DIM {
            let value = if updated {
                (*id as f32) * 0.02 + dim as f32 * 0.001
            } else {
                1.0 + ((*id * (dim as i64 + 7) + dim as i64 * 53) % 997) as f32 / 997.0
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

fn null_batch(id: i64) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    vectors.append(false);
    RecordBatch::try_new(
        vector_schema(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap()
}

async fn create_vector_table(
    ctx: &SessionContext,
    client: &Arc<MetaDataClient>,
    root: &std::path::Path,
    name: &str,
    cdc: bool,
) -> Result<lakesoul_metadata_proto::entity::TableInfo> {
    let table_ref = format!("\"lakesoul\".default.{name}");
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
    let location = root.join(name);
    let cdc_options = if cdc {
        ", 'use_cdc' 'true', 'cdc_column' 'op'"
    } else {
        ""
    };
    let balanced_options = r#", 'vector_maintenance' '{"mode":"balanced"}'"#;
    let cdc_column = if cdc { ", op VARCHAR" } else { "" };
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE {table_ref} (id BIGINT NOT NULL PRIMARY KEY, \
         vec FLOAT[]{cdc_column}) STORED AS LAKESOUL LOCATION '{}' \
         OPTIONS ('vector_index_columns' '{config}', 'hashBucketNum' '1', \
                  'file_format' 'vortex', 'vector_index_maintenance' 'deferred'{balanced_options}{cdc_options})",
        location.display(),
    ))
    .await?
    .collect()
    .await?;
    let mut info = client
        .get_table_info_by_table_name(name, "default")
        .await?
        .expect("created table metadata");
    // Keep the explicit stored policy stable for deferred setup, including CDC.
    // Unsupported ANN visibility must not prohibit ordinary LakeSoul tables.
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["vector_index_maintenance"] = serde_json::json!("deferred");
    properties["vector_maintenance"] = serde_json::json!({"mode":"balanced"});
    if cdc {
        assert_eq!(
            properties["lakesoul_cdc_change_column"], "op",
            "SQL factory preserves the effective CDC change column"
        );
        properties["use_cdc"] = serde_json::json!("true");
        properties["lakesoul_cdc_change_column"] = serde_json::json!("op");
    }
    let deferred_properties = properties.to_string();
    assert!(
        client
            .update_table_properties_if_unchanged(
                &info.table_id,
                &info.properties,
                &deferred_properties,
            )
            .await?
    );
    info.properties = deferred_properties;
    Ok(info)
}

/// Table properties as the source proof records them.
///
/// The proof certifies the native source identity; the vector index's own
/// availability marker and epoch are published by maintenance after the proof
/// is captured, so they are not part of the certified table state.
fn proof_properties(properties: &str) -> Result<serde_json::Value> {
    let mut value: serde_json::Value = serde_json::from_str(properties)?;
    if let Some(object) = value.as_object_mut() {
        object.remove("vector_index_epoch");
        object.remove("vector_index_available");
    }
    Ok(value)
}

async fn assert_proof_matches_source(
    client: &MetaDataClient,
    table_id: &str,
    proof: &IndexSourceSnapshot,
) -> Result<()> {
    let snapshot = client.vector_batch_metadata(table_id).await?.unwrap();
    assert_eq!(
        proof_properties(&proof.table_properties.to_string())?,
        proof_properties(&snapshot.table_info.properties)?,
    );
    let expected = snapshot
        .data_files
        .iter()
        .map(|file| canonical_source_path(&file.path))
        .collect::<lakesoul_metadata::Result<Vec<_>>>()?;
    assert_eq!(
        proof
            .source_files
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>(),
        expected
    );
    for (order, file) in proof.source_files.iter().enumerate() {
        assert_eq!(file.logical_file_order, order as u64);
    }
    assert_eq!(
        proof.source_partition_version,
        snapshot.partitions[0].version
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_maintenance_builds_delta_noop_and_rejects_cdc() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let table_name = format!("verified_vector_{}", uuid::Uuid::new_v4().simple());
    let info =
        create_vector_table(&ctx, &client, root.path(), &table_name, false).await?;
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let keys = vec!["id".to_string()];
    let ids = (0..64).collect::<Vec<_>>();
    table.execute_upsert(batch(&ids, false)).await?;
    assert_ne!(nearest_id(&ctx, &table_name, false).await?, 17);

    let first = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!(first.published, 1);
    assert_eq!(first.rebuilt, 1);
    assert_eq!(first.delta, 0);

    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let initial = catalog
        .resolve(&prefix)
        .await?
        .expect("initial index commit");
    let source_store = IndexSourceStore::new(client.pooled_client().lock().await.clone());
    let initial_proof = source_store
        .lookup(initial.commit_id)
        .await?
        .expect("first commit carries a source proof");
    assert!(initial_proof.visibility_complete);
    assert_eq!(
        initial_proof.protocol_version,
        lakesoul_metadata::index_source::INDEX_SOURCE_PROTOCOL_VERSION
    );
    assert_eq!(initial_proof.source_files.len(), 1);
    assert_proof_matches_source(&client, &info.table_id, &initial_proof).await?;
    assert_ne!(nearest_id(&ctx, &table_name, true).await?, 17);

    table.execute_upsert(batch(&[17], true)).await?;
    // Two deferred writes to the same key must be MOR-resolved as one latest
    // suffix row rather than replaying a caller's older batch.
    table.execute_upsert(batch(&[17], false)).await?;
    assert_ne!(nearest_id(&ctx, &table_name, false).await?, 17);
    let second = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!(second.published, 1);
    assert_eq!(second.delta, 1, "the ordered source suffix should append");
    let updated = catalog
        .resolve(&prefix)
        .await?
        .expect("updated index commit");
    assert_ne!(updated.commit_id, initial.commit_id);
    assert!(updated.mutation_head.is_some());
    assert!(updated.mutation_records > 0);
    let updated_proof = source_store
        .lookup(updated.commit_id)
        .await?
        .expect("delta commit carries a source proof");
    assert!(updated_proof.visibility_complete);
    assert!(
        updated_proof.source_partition_version > initial_proof.source_partition_version
    );
    assert!(updated_proof.source_files.len() > initial_proof.source_files.len());
    assert_eq!(updated_proof.codebook_id, initial_proof.codebook_id);
    assert_eq!(updated.generation, initial.generation);
    assert_eq!(updated.header, initial.header);
    assert_eq!(
        updated
            .segments
            .iter()
            .filter(|segment| segment.birth_version == updated.version)
            .map(|segment| segment.num_vectors)
            .sum::<u32>(),
        1,
        "the pending suffix contains one MOR-visible key",
    );
    assert_proof_matches_source(&client, &info.table_id, &updated_proof).await?;
    assert_ne!(nearest_id(&ctx, &table_name, true).await?, 17);
    assert_ne!(nearest_id(&ctx, &table_name, true).await?, 17);
    let store =
        lakesoul_datafusion::index::store_for_files(&info.table_path, &HashMap::new())?;
    let index_store = IndexStore::new(store, prefix.clone());
    let mutations = load_state(
        &index_store,
        updated.mutation_head.as_deref(),
        updated.mutation_records,
        updated.version,
    )
    .await?;
    let key_codec =
        KeyCodec::new(KeyLayout::from_schema(vector_schema().as_ref(), &keys)?)?;
    let key = key_codec.encode_batch(&batch(&[17], false))?.remove(0);
    assert_eq!(mutations.latest_revision(&key), Some(updated.version));
    assert!(!mutations.is_valid(&key, initial.version));

    let noop = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!(noop.published, 0);
    assert_eq!(noop.noop, 1);
    assert_eq!(
        catalog.resolve(&prefix).await?.unwrap().commit_id,
        updated.commit_id
    );

    // An empty data append advances the partition frontier without changing
    // files. Acknowledge it with the captured mutation chain and no segments.
    let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
    client
        .commit_data_commit_info(lakesoul_metadata_proto::entity::DataCommitInfo {
            table_id: info.table_id.clone(),
            partition_desc: "-5".to_string(),
            commit_id: Some(lakesoul_metadata_proto::entity::Uuid { high, low }),
            commit_op: lakesoul_metadata_proto::entity::CommitOp::AppendCommit as i32,
            domain: info.domain.clone(),
            ..Default::default()
        })
        .await?;
    let acknowledged = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!((acknowledged.published, acknowledged.delta), (1, 1));
    let ack = catalog.resolve(&prefix).await?.unwrap();
    assert_ne!(ack.commit_id, updated.commit_id);
    assert_eq!(ack.segments, updated.segments);
    assert_eq!(ack.mutation_head, updated.mutation_head);
    assert_eq!(ack.mutation_records, updated.mutation_records);
    assert_proof_matches_source(
        &client,
        &info.table_id,
        &source_store.lookup(ack.commit_id).await?.unwrap(),
    )
    .await?;

    // Rewrite the full current relation under a physical maintenance directory.
    // The driver must replace the generation at the original logical prefix.
    let before_compaction = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    let compact_dir = root.path().join(&table_name).join("compactdir2");
    let mut writer = create_writer_with_io_config(
        LakeSoulIOConfigBuilder::new()
            .with_prefix(compact_dir.to_string_lossy().into_owned())
            .with_schema(vector_schema())
            .with_option(OPTION_KEY_HASH_BUCKET_ID, "0")
            .with_physical_format(PhysicalFormat::Vortex)
            .build(),
    )
    .await?;
    writer.write_record_batch(batch(&ids, false)).await?;
    let outputs = writer.flush_and_close().await?;
    let compact_files = outputs
        .into_iter()
        .map(|output| DataFileInfo {
            partition_desc: "-5".to_string(),
            path: output.file_path,
            file_op: "add".to_string(),
            size: output.object_meta.size as i64,
            bucket_id: Some(0),
            file_exist_cols: output.file_exist_cols.join(","),
            ..Default::default()
        })
        .collect();
    client
        .commit_compaction(
            &table_name,
            "default",
            compact_files,
            before_compaction.partitions,
        )
        .await?;
    let rewritten = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!(rewritten.rebuilt, 1);
    let rebuilt = catalog
        .resolve(&prefix)
        .await?
        .expect("canonical rebuilt shard");
    assert!(rebuilt.generation > updated.generation);
    assert!(rebuilt.mutation_head.is_none());
    assert_eq!(
        catalog.list_shards_under(&info.table_path).await?,
        vec![prefix.clone()]
    );
    let rebuilt_proof = source_store.lookup(rebuilt.commit_id).await?.unwrap();
    assert_ne!(rebuilt_proof.codebook_id, updated_proof.codebook_id);
    assert!(
        rebuilt_proof
            .source_files
            .iter()
            .all(|file| file.path.contains("/compactdir2/"))
    );
    assert_proof_matches_source(&client, &info.table_id, &rebuilt_proof).await?;

    table.execute_upsert(null_batch(17)).await?;
    let null_update = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!((null_update.published, null_update.delta), (1, 1));
    let masked = catalog.resolve(&prefix).await?.unwrap();
    assert_eq!(
        masked.segments, rebuilt.segments,
        "null delta writes no vector segment"
    );
    assert!(masked.mutation_head.is_some());
    let null_mutations = load_state(
        &index_store,
        masked.mutation_head.as_deref(),
        masked.mutation_records,
        masked.version,
    )
    .await?;
    assert_eq!(null_mutations.latest_revision(&key), Some(masked.version));
    assert!(!null_mutations.is_valid(&key, rebuilt.version));
    assert_proof_matches_source(
        &client,
        &info.table_id,
        &source_store.lookup(masked.commit_id).await?.unwrap(),
    )
    .await?;

    let cdc_name = format!("verified_vector_cdc_{}", uuid::Uuid::new_v4().simple());
    let cdc_info =
        create_vector_table(&ctx, &client, root.path(), &cdc_name, true).await?;
    let cdc_error = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &cdc_info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await
    .expect_err("CDC source visibility is not supported by this publisher");
    assert!(cdc_error.to_string().contains("CDC tables"));
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&cdc_info.table_path)
            .await?
            .is_empty(),
        "unsupported CDC maintenance must publish no index"
    );

    client.drop_table(&table_name, "default").await?;
    client.drop_table(&cdc_name, "default").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_balanced_upserts_publish_before_returning() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("inline_verified_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["vector_index_maintenance"] = serde_json::json!("inline");
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let source = client.vector_index_catalog().source_store().await;
    let first = source
        .head_token(&prefix)
        .await?
        .expect("inline source publication");
    assert!(first.table_guard_current && first.visibility_complete);
    assert!(
        client
            .vector_index_catalog()
            .resolve(&prefix)
            .await?
            .unwrap()
            .segments
            .iter()
            .all(|segment| segment.filename.starts_with("_builds/")),
        "foreground outputs use the same protected staging protocol as worker outputs"
    );
    let queued = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(
        queued.requested_actions,
        lakesoul_metadata::maintenance::MaintenanceActions::CONSOLIDATE
    );
    assert_ne!(nearest_id(&ctx, &name, true).await?, 17);
    table.execute_upsert(batch(&[17], true)).await?;
    assert_eq!(nearest_id(&ctx, &name, true).await?, 17);
    assert_eq!(
        nearest_id(&ctx, &name, true).await?,
        17,
        "warm snapshot uses the same verified head"
    );
    let updated = source.head_token(&prefix).await?.unwrap();
    assert_eq!(
        updated.source_partition_version,
        updated.current_partition_version
    );
    assert_ne!(updated.commit_id, first.commit_id);
    table.execute_upsert(null_batch(17)).await?;
    assert_ne!(
        nearest_id(&ctx, &name, true).await?,
        17,
        "null update cannot retain the old near vector"
    );
    let masked = source.head_token(&prefix).await?.unwrap();
    assert_eq!(
        masked.source_partition_version,
        masked.current_partition_version
    );
    assert_ne!(masked.commit_id, updated.commit_id);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_consolidation_preserves_codebook_and_latest_visible_keys() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("compact_verified_{}", uuid::Uuid::new_v4().simple());
    let info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let keys = vec!["id".to_string()];
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    for updated in [true, false, true] {
        table.execute_upsert(batch(&[17], updated)).await?;
        vector_maintenance::maintain_verified_vector_indexes(
            &client,
            &info.table_id,
            &keys,
            &HashMap::new(),
        )
        .await?;
    }
    assert_eq!(nearest_id(&ctx, &name, true).await?, 17);
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let old = catalog.resolve(&prefix).await?.unwrap();
    let source = catalog.source_store().await;
    let old_proof = source.lookup(old.commit_id).await?.unwrap();
    let claim = client
        .claim_maintenance_for_partition(
            "encoded-consolidation-test",
            &info.table_id,
            "-5",
            std::time::Duration::from_secs(60),
        )
        .await?
        .unwrap();
    assert_eq!(
        vector_maintenance::consolidate_claimed_vector_indexes(
            &client,
            &claim,
            &HashMap::new(),
            1
        )
        .await?,
        1
    );
    let compacted = catalog.resolve(&prefix).await?.unwrap();
    let compacted_proof = source.lookup(compacted.commit_id).await?.unwrap();
    assert!(compacted.generation > old.generation);
    assert_eq!(compacted.header, old.header);
    assert_eq!(compacted_proof.codebook_id, old_proof.codebook_id);
    assert_eq!(compacted_proof.source_files, old_proof.source_files);
    assert_eq!(compacted.mutation_records, 0);
    assert!(compacted.mutation_head.is_none());
    assert_eq!(compacted.segments.len(), 4);
    assert_eq!(
        compacted
            .segments
            .iter()
            .map(|segment| segment.num_vectors)
            .sum::<u32>(),
        64
    );
    assert!(compacted.segments.iter().all(|segment| {
        segment
            .filename
            .starts_with(&format!("_builds/{}-", claim.lease_token))
    }));
    assert_eq!(nearest_id(&ctx, &name, true).await?, 17);
    assert!(client.complete_maintenance(&claim).await?);
    assert_eq!(
        client
            .maintenance_status(&info.table_id, "-5")
            .await?
            .unwrap()
            .state,
        lakesoul_metadata::maintenance::MaintenanceState::Idle
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

/// The default CONSOLIDATE action is a local COW rebuild: every cluster that
/// received delta postings folds into one new v0 base segment in the same
/// generation, the durable mutation chain is preserved, and the rows stay
/// visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_local_rewrite_folds_dirty_clusters_in_place() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("local_rewrite_{}", uuid::Uuid::new_v4().simple());
    let info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let keys = vec!["id".to_string()];
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    for updated in [true, false, true] {
        table.execute_upsert(batch(&[17], updated)).await?;
        vector_maintenance::maintain_verified_vector_indexes(
            &client,
            &info.table_id,
            &keys,
            &HashMap::new(),
        )
        .await?;
    }
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let catalog = client.vector_index_catalog();
    let before = catalog.resolve(&prefix).await?.unwrap();
    assert!(
        before
            .segments
            .iter()
            .any(|segment| segment.segment_version != 0),
        "test setup must leave delta segments: {:?}",
        before.segments
    );
    let mut claim = client
        .claim_maintenance_for_partition(
            "local-rewrite-test",
            &info.table_id,
            "-5",
            std::time::Duration::from_secs(60),
        )
        .await?
        .expect("maintenance claim");
    // The write path queued its catch-up; this test drives the consolidation
    // action directly, exactly like the worker's bounded pass.
    claim.actions = lakesoul_metadata::maintenance::MaintenanceActions::CONSOLIDATE;
    let published = vector_maintenance::consolidate_claimed_vector_clusters(
        &client,
        &claim,
        &HashMap::new(),
        2,
    )
    .await?;
    assert!(published >= 1, "no cluster was locally rewritten");
    let after = catalog.resolve(&prefix).await?.unwrap();
    // Same-generation atomic layout replacement: no retrain, no generation bump.
    assert_eq!(after.generation, before.generation);
    assert!(after.version > before.version);
    assert!(
        after.segments.iter().all(|segment| segment.segment_version == 0),
        "every dirty cluster must fold into one v0 base segment: {:?}",
        after
            .segments
            .iter()
            .map(|segment| (segment.cluster_id, segment.segment_version))
            .collect::<Vec<_>>()
    );
    // Folded clusters are published from this claim's staging as packed
    // references; untouched clusters keep their previous objects.
    assert_eq!(
        after
            .segments
            .iter()
            .filter(|segment| segment
                .filename
                .starts_with(&format!("_builds/{}-", claim.lease_token)))
            .count(),
        1,
        "one pack object holds every cluster folded by this pass"
    );
    assert!(
        after
            .segments
            .iter()
            .any(|segment| segment.filename.contains('#')),
        "rewritten clusters are packed in one object"
    );
    // The durable mutation chain is preserved; a repack is what clears it.
    assert_eq!(after.mutation_records, before.mutation_records);
    assert_eq!(after.mutation_head, before.mutation_head);
    assert_eq!(nearest_id(&ctx, &name, true).await?, 17);
    assert!(
        client
            .complete_vector_actions(
                &claim,
                lakesoul_metadata::maintenance::MaintenanceActions::CONSOLIDATE,
                false,
            )
            .await?
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn balanced_index_failure_does_not_fail_the_committed_lakehouse_write() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("aux_failure_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    let mut configs: serde_json::Value =
        serde_json::from_str(properties["vector_index_columns"].as_str().unwrap())?;
    configs[0]["dim"] = serde_json::json!(DIM + 1);
    properties["vector_index_columns"] = serde_json::json!(configs.to_string());
    properties["vector_index_maintenance"] = serde_json::json!("inline");
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await
        .expect(
            "derived vector failure must not report the committed table write as failed",
        );
    let count = ctx
        .sql(&format!(
            r#"SELECT COUNT(*) FROM "lakesoul".default.{name}"#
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
        64
    );
    let status = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .unwrap();
    assert!(status.requested_actions.bits() != 0 && status.last_error.is_some());
    configs[0]["dim"] = serde_json::json!(DIM);
    properties["vector_index_columns"] = serde_json::json!(configs.to_string());
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &["id".into()],
        &HashMap::new(),
    )
    .await?;
    assert_ne!(nearest_id(&ctx, &name, true).await?, 17);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn balanced_policy_preserves_cdc_creation_writes_and_tombstones() -> Result<()> {
    use arrow::array::StringArray;
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("balanced_cdc_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_vector_table(&ctx, &client, root.path(), &name, true).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["vector_index_maintenance"] = serde_json::json!("inline");
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    let cdc = |ids: &[i64], op: &str| {
        let values = batch(ids, false);
        let mut fields = values.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new("op", DataType::Utf8, true)));
        let mut columns = values.columns().to_vec();
        columns.push(Arc::new(StringArray::from(vec![op; ids.len()])));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    table
        .execute_upsert(cdc(&(0..64).collect::<Vec<_>>(), "insert"))
        .await?;
    table.execute_upsert(cdc(&[17], "delete")).await?;
    let io = lakesoul_datafusion::catalog::create_io_config_builder(
        client.clone(),
        Some(&name),
        false,
        "default",
        Default::default(),
        Default::default(),
    )
    .await?
    .build();
    assert_eq!(io.cdc_column(), "op");
    let probe = ctx
        .sql(&format!(
            r#"SELECT id,op FROM "lakesoul".default.{name} WHERE id=17"#
        ))
        .await?
        .create_physical_plan()
        .await?;
    let probed =
        datafusion::physical_plan::collect(probe.clone(), ctx.task_ctx()).await?;
    assert_eq!(
        probed.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0,
        "CDC row/plan: {probed:?}; {}",
        datafusion::physical_plan::displayable(probe.as_ref()).indent(true)
    );
    let count = ctx
        .sql(&format!(
            r#"SELECT COUNT(*) FROM "lakesoul".default.{name}"#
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
        63
    );
    assert_ne!(nearest_id(&ctx, &name, false).await?, 17);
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
            .resolve(&prefix)
            .await?
            .is_none(),
        "unsupported visibility never publishes an unproven index"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_policy_preserves_custom_merge_and_historical_views() -> Result<()> {
    use lakesoul_datafusion::datasource::table_provider::{
        LakeSoulTableProvider, TableReadSnapshot,
    };
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("lakehouse_merge_{}", uuid::Uuid::new_v4().simple());
    let cfg = serde_json::json!([{"column":"vec","dim":DIM,"nlist":4,"total_bits":7,"metric":"L2","rebuild_mode":"none","gc_enabled":false}]);
    ctx.sql(&format!(r#"CREATE EXTERNAL TABLE "lakesoul".default.{name} (id BIGINT NOT NULL PRIMARY KEY,vec FLOAT[],total BIGINT) STORED AS LAKESOUL LOCATION '{}' OPTIONS ('file_format' 'vortex','hashBucketNum' '1','vector_index_columns' '{}','vector_index_maintenance' 'deferred','vector_maintenance' '{{"mode":"balanced"}}')"#,root.path().join(&name).display(),cfg)).await?.collect().await?;
    let info = client
        .get_table_info_by_table_name(&name, "default")
        .await?
        .unwrap();
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    let values = |total: i64, updated| {
        let base = batch(&[17], updated);
        let mut fields = base.schema().fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new("total", DataType::Int64, true)));
        let mut columns = base.columns().to_vec();
        columns.push(Arc::new(Int64Array::from(vec![total])));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    table.execute_upsert(values(10, false)).await?;
    let before = client.get_all_partition_info(&info.table_id).await?[0].timestamp;
    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    table.execute_upsert(values(20, true)).await?;
    vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &["id".into()],
        &HashMap::new(),
    )
    .await?;
    let io = lakesoul_datafusion::catalog::create_io_config_builder(
        client.clone(),
        Some(&name),
        false,
        "default",
        Default::default(),
        Default::default(),
    )
    .await?;
    let plain = LakeSoulTableProvider::try_new(
        &ctx.state(),
        client.clone(),
        io.clone().build(),
        Arc::new(info.clone()),
    )
    .await?;
    use datafusion::catalog::CatalogProvider;
    use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
    let aliases = Arc::new(MemoryCatalogProvider::new());
    aliases.register_schema("public", Arc::new(MemorySchemaProvider::new()))?;
    ctx.register_catalog("compat", aliases);
    let snapshot = plain.snapshot_view(TableReadSnapshot::AsOfMs(before));
    ctx.register_table("compat.public.historical_vectors", Arc::new(snapshot))?;
    let custom = LakeSoulTableProvider::try_new(
        &ctx.state(),
        client.clone(),
        io.with_merge_op("total".into(), "SumAll".into()).build(),
        Arc::new(info.clone()),
    )
    .await?;
    assert!(custom.has_custom_merge_operators());
    ctx.register_table("compat.public.custom_vectors", Arc::new(custom))?;
    ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
        .await?
        .collect()
        .await?;
    for (view, expected) in [("custom_vectors", 30), ("historical_vectors", 10)] {
        let sql = format!(
            "SELECT total FROM compat.public.{view} ORDER BY array_distance(vec,ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 1"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let rows =
            datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?;
        assert_eq!(
            verified_query_count(plan.as_ref()),
            0,
            "{view} must retain its original read semantics"
        );
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_column_suffix_rebuilds_without_masking_inherited_vectors() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("vector_partial_{}", uuid::Uuid::new_v4().simple());
    let cfg = serde_json::json!([{"column":"vec","dim":DIM,"nlist":4,"total_bits":7,"metric":"L2","rebuild_mode":"none","gc_enabled":false}]);
    ctx.sql(&format!(r#"CREATE EXTERNAL TABLE "lakesoul".default.{name} (id BIGINT NOT NULL PRIMARY KEY,vec FLOAT[],payload BIGINT) STORED AS LAKESOUL LOCATION '{}' OPTIONS ('file_format' 'vortex','hashBucketNum' '1','vector_index_columns' '{}','vector_index_maintenance' 'deferred','vector_maintenance' '{{"mode":"balanced"}}')"#,root.path().join(&name).display(),cfg)).await?.collect().await?;
    let info = client
        .get_table_info_by_table_name(&name, "default")
        .await?
        .unwrap();
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    let full = |ids: &[i64]| {
        let mut vectors = ListBuilder::new(Float32Builder::new());
        for id in ids {
            for _ in 0..DIM {
                vectors.values().append_value(*id as f32 + 1.0);
            }
            vectors.append(true);
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(
                    "vec",
                    DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
                    true,
                ),
                Field::new("payload", DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(vectors.finish()),
                Arc::new(Int64Array::from(vec![1; ids.len()])),
            ],
        )
        .unwrap()
    };
    table
        .execute_upsert(full(&(0..64).collect::<Vec<_>>()))
        .await?;
    let keys = vec!["id".into()];
    let options = HashMap::new();
    vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &keys,
        &options,
    )
    .await?;
    assert_eq!(nearest_id(&ctx, &name, true).await?, 0);
    table.execute_upsert(full(&[63])).await?;
    let partial = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![999])),
        ],
    )?;
    table.execute_upsert(partial).await?;
    let source = client.vector_batch_metadata(&info.table_id).await?.unwrap();
    assert!(
        source
            .data_files
            .iter()
            .any(|file| !file.file_exist_cols.split(',').any(|name| name == "vec")),
        "fixture must contain an actually partial vector input"
    );
    assert_eq!(
        nearest_id(&ctx, &name, false).await?,
        0,
        "native column inheritance remains authoritative"
    );
    let report = vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &keys,
        &options,
    )
    .await?;
    assert_eq!(
        report.rebuilt, 1,
        "partial suffix requires complete native MOR input: {report:?}"
    );
    assert_eq!(
        nearest_id(&ctx, &name, true).await?,
        0,
        "missing vec must not act as explicit NULL mutation"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

fn auxiliary_batch(with_vector: bool) -> RecordBatch {
    let ids = (0..64).collect::<Vec<_>>();
    let vectors = batch(&ids, false);
    let bodies = ids
        .iter()
        .map(|id| {
            if *id == 17 {
                "isolated orchid text"
            } else {
                "ordinary plain text"
            }
        })
        .collect::<Vec<_>>();
    let mut fields = vec![
        vector_schema().field(0).clone(),
        Field::new("body", DataType::Utf8, true),
    ];
    let mut columns = vec![
        vectors.column(0).clone(),
        Arc::new(arrow::array::StringArray::from(bodies)) as arrow::array::ArrayRef,
    ];
    if with_vector {
        fields.push(vector_schema().field(1).clone());
        columns.push(vectors.column(1).clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

async fn create_auxiliary_table(
    ctx: &SessionContext,
    client: &Arc<MetaDataClient>,
    root: &std::path::Path,
    name: &str,
    with_vector: bool,
    options: &str,
) -> Result<lakesoul_metadata_proto::entity::TableInfo> {
    let vector_column = if with_vector { ", vec FLOAT[]" } else { "" };
    let vector_options = if with_vector {
        let configs = serde_json::json!([{
            "column":"vec", "dim":DIM, "nlist":4, "total_bits":7,
            "metric":"L2", "rebuild_mode":"none", "gc_enabled":false
        }]);
        format!(", 'vector_index_columns' '{configs}'")
    } else {
        String::new()
    };
    let text_configs = r#"[{"column":"body","tokenizer":"default","with_positions":true,"rebuild_mode":"none","gc_enabled":false}]"#;
    ctx.sql(&format!(
        r#"CREATE EXTERNAL TABLE "lakesoul".default.{name}
            (id BIGINT NOT NULL PRIMARY KEY, body VARCHAR{vector_column})
            STORED AS LAKESOUL LOCATION '{}'
            OPTIONS ('file_format' 'vortex', 'hashBucketNum' '1',
                     'text_index_columns' '{text_configs}'{vector_options}{options})"#,
        root.join(name).display(),
    ))
    .await?
    .collect()
    .await?;
    Ok(client
        .get_table_info_by_table_name(name, "default")
        .await?
        .expect("created isolated auxiliary table"))
}

async fn assert_native_auxiliary_rows(ctx: &SessionContext, name: &str) -> Result<()> {
    let rows = ctx
        .sql(&format!(
            r#"SELECT COUNT(*) FROM "lakesoul".default.{name}"#
        ))
        .await?
        .collect()
        .await?;
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        64,
        "Native DATA remains committed independently of vector maintenance"
    );
    Ok(())
}

async fn assert_inline_text(
    ctx: &SessionContext,
    client: &Arc<MetaDataClient>,
    info: &lakesoul_metadata_proto::entity::TableInfo,
) -> Result<()> {
    let text = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    let prefixes = text.list_shards_under(&info.table_path).await?;
    assert!(
        !prefixes.is_empty(),
        "Text index must be built before write returns"
    );
    for prefix in prefixes {
        assert!(
            !text
                .resolve(&prefix)
                .await?
                .expect("Text commit")
                .segments
                .is_empty()
        );
    }
    let rows = ctx
        .sql(&format!(
            r#"SELECT id FROM "lakesoul".default.{} WHERE text_match(body, 'orchid') LIMIT 10"#,
            info.table_name
        ))
        .await?
        .collect()
        .await?;
    let ids = rows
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
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![17]);
    Ok(())
}

async fn native_auxiliary_stamp(
    client: &Arc<MetaDataClient>,
    info: &lakesoul_metadata_proto::entity::TableInfo,
) -> Result<serde_json::Value> {
    let parts = client.get_all_partition_info(&info.table_id).await?;
    let parts = parts
        .iter()
        .map(|part| {
            (
                part.partition_desc.clone(),
                part.version,
                lakesoul_datafusion::vector_query_source::snapshot_ids(part),
            )
        })
        .collect::<Vec<_>>();
    let files = client
        .get_data_files_by_table_name(&info.table_name, "default")
        .await?;
    assert!(files.iter().all(|path| path.ends_with(".vortex")));
    Ok(serde_json::json!({"partitions":parts,"files":files}))
}

#[test]
fn vector_owned_property_defaults_match_native() -> Result<()> {
    use lakesoul_datafusion::catalog::LakeSoulTableProperty;
    let empty = serde_json::to_value(LakeSoulTableProperty::default())?;
    assert_eq!(empty, serde_json::json!({}));
    let raw = serde_json::json!({
        "file_format":"vortex", "index_maintenance":"deferred",
        "vector_index_maintenance":17
    });
    let properties: LakeSoulTableProperty = serde_json::from_value(raw)?;
    assert_eq!(properties.index_maintenance.as_deref(), Some("deferred"));
    assert!(properties.vector_index_maintenance.is_none());
    let encoded = serde_json::to_value(properties)?;
    assert!(encoded.get("vector_index_maintenance").is_none());
    assert!(encoded.get("vector_maintenance").is_none());
    assert_eq!(encoded["index_maintenance"], "deferred");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_owned_defer_keeps_mixed_text_inline_until_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    for (options, shared_mode) in [
        (
            r#", 'vector_maintenance' '{"mode":"balanced"}', 'vector_index_maintenance' 'deferred'"#,
            None,
        ),
        (
            r#", 'vector_maintenance' '{"mode":"balanced"}', 'vector_index_maintenance' 'deferred', 'index_maintenance' 'inline'"#,
            Some("inline"),
        ),
    ] {
        let name = format!("mixed_vector_defer_{}", uuid::Uuid::new_v4().simple());
        let info =
            create_auxiliary_table(&ctx, &client, root.path(), &name, true, options)
                .await?;
        let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        assert_eq!(properties["vector_index_maintenance"], "deferred");
        assert_eq!(
            properties
                .get("index_maintenance")
                .and_then(serde_json::Value::as_str),
            shared_mode,
        );
        let table = LakeSoulTable::try_new_with_client_and_table_info(
            client.clone(),
            info.clone(),
        )
        .await?;
        table.execute_upsert(auxiliary_batch(true)).await?;
        assert_native_auxiliary_rows(&ctx, &name).await?;
        assert_inline_text(&ctx, &client, &info).await?;
        assert!(
            client
                .vector_index_catalog()
                .list_shards_under(&info.table_path)
                .await?
                .is_empty()
        );
        let before = native_auxiliary_stamp(&client, &info).await?;
        let worker = lakesoul_datafusion::vector_worker::VectorWorkerConfig {
            table_id: Some(info.table_id.clone()),
            ..Default::default()
        };
        let report = lakesoul_datafusion::vector_worker::run_vector_maintenance_once(
            client.clone(),
            &format!("mixed-vector-worker-{}", uuid::Uuid::new_v4().simple()),
            HashMap::new(),
            &worker,
        )
        .await?;
        assert!(
            report.catchup.published > 0,
            "explicit worker serves deferred vector work: {report:?}"
        );
        assert!(
            !client
                .vector_index_catalog()
                .list_shards_under(&info.table_path)
                .await?
                .is_empty()
        );
        assert_eq!(before, native_auxiliary_stamp(&client, &info).await?);
        assert_inline_text(&ctx, &client, &info).await?;
        client
            .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_owned_options_preserve_text_defaults_and_shared_defer() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("pure_text_defaults_{}", uuid::Uuid::new_v4().simple());
    let info = create_auxiliary_table(
        &ctx,
        &client,
        root.path(),
        &name,
        false,
        ", 'vector_index_maintenance' 'ignored_without_vector_opt_in'",
    )
    .await?;
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    for key in [
        "index_maintenance",
        "vector_index_maintenance",
        "vector_maintenance",
        "vector_index_columns",
    ] {
        assert!(
            properties.get(key).is_none(),
            "Text fixture should omit vector properties and use the shared default: {key}"
        );
    }
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table.execute_upsert(auxiliary_batch(false)).await?;
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_inline_text(&ctx, &client, &info).await?;
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;

    let name = format!("shared_aux_defer_{}", uuid::Uuid::new_v4().simple());
    let info = create_auxiliary_table(
        &ctx, &client, root.path(), &name, true,
        r#", 'vector_maintenance' '{"mode":"balanced"}', 'vector_index_maintenance' 'inline', 'index_maintenance' 'deferred'"#,
    ).await?;
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert_eq!(properties["index_maintenance"], "deferred");
    assert_eq!(properties["vector_index_maintenance"], "inline");
    assert_eq!(properties["vector_index_available"], false);
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table.execute_upsert(auxiliary_batch(true)).await?;
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    let text = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    assert!(
        text.list_shards_under(&info.table_path).await?.is_empty(),
        "existing shared deferred property still defers BOTH indexes"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_owned_failure_keeps_text_inline_and_manual_errors() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("mixed_vector_failure_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_auxiliary_table(
        &ctx, &client, root.path(), &name, true,
        r#", 'vector_maintenance' '{"mode":"balanced"}', 'vector_index_maintenance' 'inline'"#,
    ).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert_eq!(properties["vector_index_maintenance"], "inline");
    assert!(properties.get("index_maintenance").is_none());
    let mut configs: serde_json::Value =
        serde_json::from_str(properties["vector_index_columns"].as_str().unwrap())?;
    configs[0]["dim"] = serde_json::json!(DIM + 1);
    properties["vector_index_columns"] = serde_json::json!(configs.to_string());
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info.properties = properties.to_string();
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table
        .execute_upsert(auxiliary_batch(true))
        .await
        .expect("optional vector failure cannot overturn Native DATA success");
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_inline_text(&ctx, &client, &info).await?;
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    let before = native_auxiliary_stamp(&client, &info).await?;
    assert!(
        lakesoul_datafusion::vector_index::rebuild_vector_index(
            client.as_ref(),
            &name,
            "default",
            &["id".to_owned()],
            Default::default(),
        )
        .await
        .is_err(),
        "manual index build still reports the dimension error"
    );
    assert_eq!(before, native_auxiliary_stamp(&client, &info).await?);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_owned_defer_preserves_text_parse_errors() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("vector_defer_text_error_{}", uuid::Uuid::new_v4().simple());
    let info = create_auxiliary_table(
        &ctx, &client, root.path(), &name, true,
        r#", 'vector_maintenance' '{"mode":"balanced"}', 'vector_index_maintenance' 'deferred'"#,
    ).await?;
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table.execute_upsert(auxiliary_batch(true)).await?;
    let before = native_auxiliary_stamp(&client, &info).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["text_index_columns"] = serde_json::json!("not valid text-index JSON");
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    let files = client
        .get_data_files_by_table_name(&name, "default")
        .await?;
    let index_files = HashMap::from([("-5".to_owned(), (files, 64u64))]);
    assert!(
        lakesoul_datafusion::datasource::file_format::maintain_indexes(
            &client,
            &info,
            &["id".to_owned()],
            &Default::default(),
            &index_files,
        )
        .await
        .is_err(),
        "vector-only deferral must not bypass or suppress pre-existing Text parse errors"
    );
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_eq!(before, native_auxiliary_stamp(&client, &info).await?);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_admission_leaves_work_queued_for_a_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("admission_defer_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["vector_index_maintenance"] = serde_json::json!("inline");
    properties["vector_inline_admission"] = serde_json::json!({"mode": "defer"});
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let source = client.vector_index_catalog().source_store().await;
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    assert!(
        source.head_token(&prefix).await?.is_none(),
        "defer admission must not publish inside the write call"
    );
    // The work must remain queued with catch-up actions for an independent
    // worker: the write call itself neither claims nor drops it.
    let queued = client
        .maintenance_status(&info.table_id, "-5")
        .await?
        .expect("deferred admission keeps a queue entry");
    assert!(
        queued
            .requested_actions
            .contains(lakesoul_metadata::maintenance::MaintenanceActions::INDEX_CATCHUP),
        "deferred admission must request index catch-up, got {:?}",
        queued.requested_actions
    );
    assert!(
        queued.desired_source_version > queued.completed_source_version,
        "deferred catch-up stays pending until a worker advances it"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_lag_budget_claims_the_write_inline() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("admission_lag_{}", uuid::Uuid::new_v4().simple());
    let mut info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["vector_index_maintenance"] = serde_json::json!("inline");
    properties["vector_inline_admission"] =
        serde_json::json!({"mode": "lag", "max_index_lag_ms": 1});
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    info = client
        .get_table_info_by_table_id(&info.table_id)
        .await?
        .unwrap();
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let source = client.vector_index_catalog().source_store().await;
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    assert!(
        source.head_token(&prefix).await?.is_none(),
        "the first write inside the lag window only enqueues"
    );
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    table.execute_upsert(batch(&[64], false)).await?;
    let published = source
        .head_token(&prefix)
        .await?
        .expect("an exhausted lag budget must claim the write inline");
    assert!(published.table_guard_current && published.visibility_complete);
    assert_eq!(
        published.source_partition_version, published.current_partition_version,
        "inline catch-up must cover the latest committed source"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}
