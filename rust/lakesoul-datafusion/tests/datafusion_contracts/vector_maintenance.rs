// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Native verified vector maintenance against an isolated metadata database.
//!
//! This binary intentionally creates UUID-named tables under a temporary
//! directory and never runs global metadata cleanup.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Float32Builder, Int64Array, ListBuilder, RecordBatch, StringArray};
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

fn cdc_batch(ids: &[i64], op: &str) -> RecordBatch {
    let values = batch(ids, false);
    let mut fields = values.schema().fields().iter().cloned().collect::<Vec<_>>();
    fields.push(Arc::new(Field::new("op", DataType::Utf8, true)));
    let mut columns = values.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![op; ids.len()])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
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
    let cdc_column = if cdc { ", op VARCHAR" } else { "" };
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE {table_ref} (id BIGINT NOT NULL PRIMARY KEY, \
         vec FLOAT[]{cdc_column}) STORED AS LAKESOUL LOCATION '{}' \
         OPTIONS ('vector_index_columns' '{config}', 'hashBucketNum' '1', \
                  'file_format' 'vortex'{cdc_options})",
        location.display(),
    ))
    .await?
    .collect()
    .await?;
    let info = client
        .get_table_info_by_table_name(name, "default")
        .await?
        .expect("created table metadata");
    if cdc {
        let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        assert_eq!(
            properties["lakesoul_cdc_change_column"], "op",
            "SQL factory preserves the effective CDC change column"
        );
        assert_eq!(properties["use_cdc"], "true");
    }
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
    let cdc_table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        cdc_info.clone(),
    )
    .await?;
    let cdc_ids = (0..8).collect::<Vec<_>>();
    cdc_table
        .execute_upsert(cdc_batch(&cdc_ids, "insert"))
        .await?;
    cdc_table.execute_upsert(cdc_batch(&[3], "delete")).await?;
    let cdc_report = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &cdc_info.table_id,
        &keys,
        &HashMap::new(),
    )
    .await?;
    assert_eq!(
        cdc_report.published, 1,
        "CDC table must get a verified index"
    );
    let cdc_prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &cdc_info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let cdc_view = catalog
        .resolve(&cdc_prefix)
        .await?
        .expect("CDC index commit");
    let cdc_proof = source_store
        .lookup(cdc_view.commit_id)
        .await?
        .expect("CDC commit carries a source proof");
    assert!(cdc_proof.visibility_complete);
    assert!(
        cdc_proof.cdc_visibility_complete,
        "CDC proof must certify delete-tombstone visibility"
    );
    assert_proof_matches_source(&client, &cdc_info.table_id, &cdc_proof).await?;
    // The verified index-only query path must serve CDC tables now.
    let nearest = nearest_id(&ctx, &cdc_name, true).await?;
    assert!(
        cdc_ids.contains(&nearest) && nearest != 3,
        "CDC index-only query returned {nearest}"
    );

    client.drop_table(&table_name, "default").await?;
    client.drop_table(&cdc_name, "default").await?;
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
    // No index was published for the invalid configuration; nothing in the
    // write path attempted an inline build or enqueued work.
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
            .is_none(),
        "deferred writes must not publish an index"
    );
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
    let info = create_vector_table(&ctx, &client, root.path(), &name, true).await?;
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
    let report = vector_maintenance::maintain_verified_vector_indexes(
        client.as_ref(),
        &info.table_id,
        &["id".to_string()],
        &HashMap::new(),
    )
    .await?;
    assert!(report.published >= 1, "CDC table must publish an index");
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let view = client
        .vector_index_catalog()
        .resolve(&prefix)
        .await?
        .expect("CDC table must resolve a verified index");
    let proof = IndexSourceStore::new(client.pooled_client().lock().await.clone())
        .lookup(view.commit_id)
        .await?
        .expect("CDC commit carries a source proof");
    assert!(proof.visibility_complete && proof.cdc_visibility_complete);
    // ANN index-only must exclude the deleted key and still return every
    // visible row.
    ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
        .await?
        .collect()
        .await?;
    ctx.sql("SET lakesoul_vector_search.nprobe = 4")
        .await?
        .collect()
        .await?;
    let query = format!(
        r#"SELECT id FROM "lakesoul".default.{name} ORDER BY array_distance(vec, ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 64"#
    );
    let plan = ctx.sql(&query).await?.create_physical_plan().await?;
    let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?;
    assert!(verified_query_count(plan.as_ref()) > 0, "{plan:?}");
    let mut ids = Vec::new();
    for batch in &rows {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.values().iter().copied());
    }
    assert_eq!(ids.len(), 63, "deleted CDC key must be masked once");
    assert!(
        !ids.contains(&17),
        "deleted CDC key returned by ANN: {ids:?}"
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
    ctx.sql(&format!(r#"CREATE EXTERNAL TABLE "lakesoul".default.{name} (id BIGINT NOT NULL PRIMARY KEY,vec FLOAT[],total BIGINT) STORED AS LAKESOUL LOCATION '{}' OPTIONS ('file_format' 'vortex','hashBucketNum' '1','vector_index_columns' '{}')"#,root.path().join(&name).display(),cfg)).await?.collect().await?;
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
    ctx.sql(&format!(r#"CREATE EXTERNAL TABLE "lakesoul".default.{name} (id BIGINT NOT NULL PRIMARY KEY,vec FLOAT[],payload BIGINT) STORED AS LAKESOUL LOCATION '{}' OPTIONS ('file_format' 'vortex','hashBucketNum' '1','vector_index_columns' '{}')"#,root.path().join(&name).display(),cfg)).await?.collect().await?;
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

async fn catch_up_text(client: &Arc<MetaDataClient>, name: &str) -> Result<()> {
    let built = lakesoul_datafusion::index_maintenance::build_pending_indices(
        client.clone(),
        name,
        "default",
    )
    .await?;
    assert!(
        built > 0,
        "the text maintenance worker must build the deferred shard"
    );
    Ok(())
}

async fn assert_no_text_shards(
    client: &Arc<MetaDataClient>,
    info: &lakesoul_metadata_proto::entity::TableInfo,
) -> Result<()> {
    let text = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    assert!(
        text.list_shards_under(&info.table_path).await?.is_empty(),
        "a deferred write must not build the text index before the worker runs"
    );
    Ok(())
}

async fn assert_text_index(
    ctx: &SessionContext,
    client: &Arc<MetaDataClient>,
    info: &lakesoul_metadata_proto::entity::TableInfo,
) -> Result<()> {
    let text = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    let prefixes = text.list_shards_under(&info.table_path).await?;
    assert!(
        !prefixes.is_empty(),
        "Text index must be built by the maintenance worker"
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
async fn vector_owned_defer_keeps_mixed_text_deferred_until_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("mixed_vector_default_{}", uuid::Uuid::new_v4().simple());
    // Both declarations are automatic deferred maintenance: the default write
    // commits data only, and each worker catches up its own index kind.
    let info =
        create_auxiliary_table(&ctx, &client, root.path(), &name, true, "").await?;
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert!(properties.get("index_maintenance").is_none());
    assert!(properties.get("vector_index_maintenance").is_none());
    assert!(properties.get("vector_maintenance").is_none());
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table.execute_upsert(auxiliary_batch(true)).await?;
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_no_text_shards(&client, &info).await?;
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    catch_up_text(&client, &name).await?;
    assert_text_index(&ctx, &client, &info).await?;
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty(),
        "the text worker must not build vector shards"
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
        "the default worker serves vector work: {report:?}"
    );
    assert!(
        !client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    assert_eq!(before, native_auxiliary_stamp(&client, &info).await?);
    assert_text_index(&ctx, &client, &info).await?;
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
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
    let info =
        create_auxiliary_table(&ctx, &client, root.path(), &name, false, "").await?;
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
    assert_no_text_shards(&client, &info).await?;
    catch_up_text(&client, &name).await?;
    assert_text_index(&ctx, &client, &info).await?;
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;

    // Explicit `inline` vector maintenance is rejected at creation time.
    let inline_name = format!("shared_aux_inline_{}", uuid::Uuid::new_v4().simple());
    let inline_config = serde_json::json!([{
        "column":"vec", "dim":DIM, "nlist":4, "total_bits":7,
        "metric":"L2", "rebuild_mode":"none", "gc_enabled":false
    }]);
    let inline_sql = format!(
        r#"CREATE EXTERNAL TABLE "lakesoul".default.{inline_name}
            (id BIGINT NOT NULL PRIMARY KEY, body VARCHAR, vec FLOAT[])
            STORED AS LAKESOUL LOCATION '{}'
            OPTIONS ('file_format' 'vortex', 'hashBucketNum' '1',
                     'vector_index_columns' '{inline_config}',
                     'vector_index_maintenance' 'unsupported')"#,
        root.path().join(&inline_name).display(),
    );
    assert!(
        ctx.sql(&inline_sql).await.is_err(),
        "explicit inline vector maintenance must be rejected"
    );

    let name = format!("shared_aux_defer_{}", uuid::Uuid::new_v4().simple());
    let info = create_auxiliary_table(
        &ctx,
        &client,
        root.path(),
        &name,
        true,
        r#", 'index_maintenance' 'deferred'"#,
    )
    .await?;
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert_eq!(properties["index_maintenance"], "deferred");
    assert!(properties.get("vector_index_maintenance").is_none());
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
    // Each worker publishes only its own index kind.
    catch_up_text(&client, &name).await?;
    assert_text_index(&ctx, &client, &info).await?;
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty(),
        "the text worker must leave vector shards for the vector worker"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_owned_deferred_failure_keeps_text_deferred_and_manual_errors()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("mixed_vector_failure_{}", uuid::Uuid::new_v4().simple());
    let mut info =
        create_auxiliary_table(&ctx, &client, root.path(), &name, true, "").await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert!(properties.get("index_maintenance").is_none());
    assert!(properties.get("vector_index_maintenance").is_none());
    assert_eq!(properties["vector_index_available"], false);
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
    assert_no_text_shards(&client, &info).await?;
    catch_up_text(&client, &name).await?;
    assert_text_index(&ctx, &client, &info).await?;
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
async fn deferred_text_parse_errors_are_reported_by_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("vector_defer_text_error_{}", uuid::Uuid::new_v4().simple());
    let info =
        create_auxiliary_table(&ctx, &client, root.path(), &name, true, "").await?;
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table
        .execute_upsert(auxiliary_batch(true))
        .await
        .expect("a deferred write commits data without parsing derived index configs");
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_no_text_shards(&client, &info).await?;
    let before = native_auxiliary_stamp(&client, &info).await?;
    let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    properties["text_index_columns"] = serde_json::json!("not valid text-index JSON");
    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await?;
    assert!(
        lakesoul_datafusion::index_maintenance::build_pending_indices(
            client.clone(),
            &name,
            "default",
        )
        .await
        .is_err(),
        "the text maintenance worker must report a malformed text_index_columns property"
    );
    assert_native_auxiliary_rows(&ctx, &name).await?;
    assert_no_text_shards(&client, &info).await?;
    assert_eq!(before, native_auxiliary_stamp(&client, &info).await?);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_maintenance_off_skips_all_automatic_index_work() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        client.clone(),
        &CoreArgs::default(),
        create_lakesoul_session_config()?,
    )?;
    let name = format!("maintenance_off_{}", uuid::Uuid::new_v4().simple());
    let info = create_auxiliary_table(
        &ctx,
        &client,
        root.path(),
        &name,
        true,
        ", 'index_maintenance' 'off'",
    )
    .await?;
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    assert_eq!(properties["index_maintenance"], "off");
    assert_eq!(properties["vector_index_available"], false);
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info.clone())
            .await?;
    table.execute_upsert(auxiliary_batch(true)).await?;
    assert_native_auxiliary_rows(&ctx, &name).await?;
    let text = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    assert!(
        text.list_shards_under(&info.table_path).await?.is_empty(),
        "index_maintenance=off must skip automatic text builds"
    );
    assert_eq!(
        lakesoul_datafusion::index_maintenance::build_pending_indices(
            client.clone(),
            &name,
            "default",
        )
        .await?,
        0,
        "automatic text catch-up must skip an off table"
    );
    assert!(
        text.list_shards_under(&info.table_path).await?.is_empty(),
        "off must keep text shards empty after a worker pass"
    );
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    let worker = lakesoul_datafusion::vector_worker::VectorWorkerConfig {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let report = lakesoul_datafusion::vector_worker::run_vector_maintenance_once(
        client.clone(),
        &format!("off-worker-{}", uuid::Uuid::new_v4().simple()),
        HashMap::new(),
        &worker,
    )
    .await?;
    assert_eq!(
        report.reconciled, 0,
        "off tables are not reconciled: {report:?}"
    );
    assert_eq!(report.completed, 0);
    assert!(
        client
            .vector_index_catalog()
            .list_shards_under(&info.table_path)
            .await?
            .is_empty()
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_write_is_published_by_a_worker() -> Result<()> {
    let root = tempfile::tempdir()?;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let ctx = create_lakesoul_session_ctx_with_config(
        Arc::clone(&client),
        &CoreArgs::default(),
        create_lakesoul_session_config()?.with_batch_size(256),
    )?;
    let name = format!("deferred_worker_{}", uuid::Uuid::new_v4().simple());
    let info = create_vector_table(&ctx, &client, root.path(), &name, false).await?;
    let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
        &info.table_path,
        "-5",
        0,
        lakesoul_common::IndexKind::Vector,
        "vec",
    )?;
    let source = client.vector_index_catalog().source_store().await;
    let table = LakeSoulTable::try_new_with_client_and_table_info(
        Arc::clone(&client),
        info.clone(),
    )
    .await?;
    table
        .execute_upsert(batch(&(0..64).collect::<Vec<_>>(), false))
        .await?;
    // The write path is deferred-only: it commits data and never publishes or
    // queues vector work itself.  An independent worker (here the library
    // entry point) does catch-up and LIRE consolidation.
    assert!(
        source.head_token(&prefix).await?.is_none(),
        "a deferred write must not publish inside the write call"
    );
    lakesoul_datafusion::vector_maintenance::maintain_verified_vector_indexes(
        &client,
        &info.table_id,
        &["id".into()],
        &HashMap::new(),
    )
    .await?;
    let published = source
        .head_token(&prefix)
        .await?
        .expect("the worker publishes the deferred index");
    assert!(published.table_guard_current && published.visibility_complete);
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await?;
    Ok(())
}
