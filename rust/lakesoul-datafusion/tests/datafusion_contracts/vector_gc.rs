// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Isolated vector index GC coverage; these tests never run global metadata cleanup.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lakesoul_common::IndexKind;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexSourcePublication, VectorGcAdmission, VectorSegmentEntry,
    normalize_index_prefix,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef};
use lakesoul_metadata_proto::entity::TableInfo;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;

use lakesoul_datafusion::index::gc::gc_shard_page;

#[path = "vector_gc/manual_safety.rs"]
mod manual_safety;

#[path = "vector_gc/retirement_registry.rs"]
mod retirement_registry;

async fn create_table(client: &MetaDataClientRef, table_path: String) -> TableInfo {
    create_table_with_properties(client, table_path, "{}".to_string()).await
}

async fn create_table_with_properties(
    client: &MetaDataClientRef,
    table_path: String,
    properties: String,
) -> TableInfo {
    let id = uuid::Uuid::new_v4();
    let info = TableInfo {
        table_id: format!("table_{id}"),
        table_name: format!("vector_gc_{}", id.simple()),
        table_namespace: "default".into(),
        table_path,
        table_schema: "[]".into(),
        table_schema_arrow_ipc: Vec::new(),
        table_schema_arrow_ipc_json_hash: String::new(),
        properties,
        partitions: "p;id".into(),
        domain: "public".into(),
        ..Default::default()
    };
    client.create_table(info.clone()).await.unwrap();
    info
}

fn segment(filename: &str) -> VectorSegmentEntry {
    VectorSegmentEntry {
        cluster_id: 0,
        segment_version: 0,
        filename: filename.to_string(),
        num_vectors: 1,
        file_size: 4,
        data_files: Vec::new(),
        birth_version: 0,
    }
}

async fn publish_proven_generations(
    client: &MetaDataClientRef,
    info: &TableInfo,
    partition: &str,
    retired: &[&str],
) -> String {
    let path = format!("{}/{partition}/part-gc_0.vortex", info.table_path);
    client
        .commit_data_files(
            &info.table_name,
            &info.table_namespace,
            vec![DataFileInfo {
                partition_desc: partition.to_owned(),
                path: path.clone(),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
    let snapshot = client
        .vector_batch_metadata(&info.table_id)
        .await
        .unwrap()
        .unwrap();
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &[canonical_source_path(&path).unwrap()],
        IndexSourceCapture {
            partition_desc: partition.to_owned(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "gc-test-schema".into(),
            codebook_id: "gc-test-codebook".into(),
            visibility_complete: true,
        },
    )
    .unwrap();
    let prefix =
        canonical_index_prefix(&info.table_path, partition, 0, IndexKind::Vector, "vec")
            .unwrap();
    let catalog = client.vector_index_catalog();
    let mut expected = (0, 0);
    if !retired.is_empty() {
        let old = catalog
            .commit_with_source(
                &prefix,
                b"header",
                &retired.iter().map(|name| segment(name)).collect::<Vec<_>>(),
                IndexSourcePublication {
                    mode: CommitMode::Rebuild,
                    expected,
                    mutation_head: None,
                    mutation_records: 0,
                    source: &proof,
                },
            )
            .await
            .unwrap();
        expected = (old.generation, old.version);
    }
    catalog
        .commit_with_source(
            &prefix,
            b"header",
            &[segment("cluster_current.seg")],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected,
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .unwrap();
    prefix
}

async fn put(store: &Arc<dyn ObjectStore>, path: &Path) {
    store
        .put(path, Bytes::from_static(b"obj").into())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_vector_gc_defers_unproven_head_and_preserves_all_bytes() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let id = uuid::Uuid::new_v4();
    let temp = tempfile::tempdir().unwrap();
    let table_path = temp
        .path()
        .join(format!("table-{id}"))
        .to_string_lossy()
        .into_owned();
    let properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [{"column": "vec", "dim": 2, "gc_enabled": true,
            "gc_grace_seconds": 0, "gc_keep_generations": 1}]
    });
    let info =
        create_table_with_properties(&client, table_path.clone(), properties.to_string())
            .await;
    let prefix =
        canonical_index_prefix(&table_path, "-5", 0, IndexKind::Vector, "vec").unwrap();
    let directory = std::path::PathBuf::from(&prefix);
    std::fs::create_dir_all(&directory).unwrap();
    let obsolete = directory.join("obsolete.seg");
    let current = directory.join("current.seg");
    std::fs::write(&obsolete, b"obsolete-vector-index").unwrap();
    std::fs::write(&current, b"current").unwrap();
    let old_time = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::open(&obsolete)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(old_time))
        .unwrap();
    std::fs::File::open(&current)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(old_time))
        .unwrap();
    let catalog = client.vector_index_catalog();
    catalog
        .commit(
            &prefix,
            b"head",
            &[segment("current.seg")],
            CommitMode::Rebuild,
        )
        .await
        .unwrap();
    let mut cursor = lakesoul_datafusion::vector_gc::VectorGcCursor {
        table_id: Some(info.table_id.clone()),
        ..Default::default()
    };
    let report = lakesoul_datafusion::vector_gc::sweep_vector_index_pages(
        client.clone(),
        &HashMap::new(),
        &mut cursor,
        8,
        4,
        64,
    )
    .await
    .unwrap();
    assert!(
        !report.complete,
        "a skipped unsafe shard is not a completed sweep"
    );
    assert_eq!(report.shards_deferred, 1);
    assert_eq!(report.objects_scanned, 0);
    assert_eq!(report.objects_deleted, 0);
    assert_eq!(report.bytes_deleted, 0);
    assert_eq!(report.effective_grace_seconds, 300, "zero grace is clamped");
    assert!(
        obsolete.exists(),
        "a filename alone is not ownership/retirement proof"
    );
    assert!(
        current.exists(),
        "unproven current reference is never touched"
    );
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_gc_round_robins_deferrals_with_single_connection() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let balanced_root = tempfile::tempdir().unwrap();
    let legacy_root = tempfile::tempdir().unwrap();
    let malformed_root = tempfile::tempdir().unwrap();
    let vector_config = |column: &str, gc_enabled: bool| {
        serde_json::json!({
            "column": column,
            "dim": 2,
            "gc_enabled": gc_enabled,
            "gc_grace_seconds": 0,
            "gc_keep_generations": 1
        })
    };
    let balanced_properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [
            vector_config("vec", true),
            vector_config("disabled", false)
        ]
    })
    .to_string();
    let legacy_properties = serde_json::json!({
        "vector_maintenance": {"mode": "legacy"},
        "vector_index_columns": [vector_config("vec", true)]
    })
    .to_string();
    let malformed_properties = serde_json::json!({
        "vector_maintenance": "balanced",
        "vector_index_columns": [vector_config("vec", true)]
    })
    .to_string();
    let balanced = create_table_with_properties(
        &client,
        balanced_root.path().to_string_lossy().into_owned(),
        balanced_properties,
    )
    .await;
    let legacy = create_table_with_properties(
        &client,
        legacy_root.path().to_string_lossy().into_owned(),
        legacy_properties,
    )
    .await;
    let malformed = create_table_with_properties(
        &client,
        malformed_root.path().to_string_lossy().into_owned(),
        malformed_properties,
    )
    .await;
    // This is also the pool-size-one regression. The test launcher sets
    // LAKESOUL_PG_POOL_SIZE=1 for an isolated invocation of this test.
    let catalog = client.vector_index_catalog();
    let mut enabled_prefixes = Vec::new();
    for partition in 0..6 {
        let prefix = canonical_index_prefix(
            &balanced.table_path,
            &format!("p={partition}"),
            0,
            IndexKind::Vector,
            "vec",
        )
        .unwrap();
        if partition == 0 {
            catalog
                .commit(
                    &prefix,
                    b"old",
                    &[segment("cluster_0000_v0000.seg")],
                    CommitMode::Rebuild,
                )
                .await
                .unwrap();
        }
        catalog
            .commit(&prefix, b"head", &[], CommitMode::Rebuild)
            .await
            .unwrap();
        enabled_prefixes.push(prefix);
    }
    let disabled_prefix = canonical_index_prefix(
        &balanced.table_path,
        "p=0",
        0,
        IndexKind::Vector,
        "disabled",
    )
    .unwrap();
    catalog
        .commit(&disabled_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let legacy_prefix =
        canonical_index_prefix(&legacy.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .unwrap();
    catalog
        .commit(&legacy_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let malformed_prefix =
        canonical_index_prefix(&malformed.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .unwrap();
    catalog
        .commit(&malformed_prefix, b"header", &[], CommitMode::Rebuild)
        .await
        .unwrap();

    let balanced_store = lakesoul_datafusion::index::store_for_files(
        &balanced.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let disabled_store = lakesoul_datafusion::index::store_for_files(
        &balanced.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let legacy_store =
        lakesoul_datafusion::index::store_for_files(&legacy.table_path, &HashMap::new())
            .unwrap();
    let malformed_store = lakesoul_datafusion::index::store_for_files(
        &malformed.table_path,
        &HashMap::new(),
    )
    .unwrap();
    let eligible_orphan =
        Path::from(format!("{}/cluster_0000_v0000.seg", enabled_prefixes[0]));
    put(&balanced_store, &eligible_orphan).await;
    let disabled_orphan = Path::from(format!("{disabled_prefix}/cluster_0000_v0000.seg"));
    let legacy_orphan = Path::from(format!("{legacy_prefix}/cluster_0000_v0000.seg"));
    let malformed_orphan =
        Path::from(format!("{malformed_prefix}/cluster_0000_v0000.seg"));
    for (store, path) in [
        (&disabled_store, &disabled_orphan),
        (&legacy_store, &legacy_orphan),
        (&malformed_store, &malformed_orphan),
    ] {
        put(store, path).await;
    }

    let mut cursor = lakesoul_datafusion::vector_gc::VectorGcCursor {
        table_id: Some(balanced.table_id.clone()),
        ..Default::default()
    };
    let mut last_prefixes = Vec::new();
    for _ in 0..3 {
        let report = lakesoul_datafusion::vector_gc::sweep_vector_maintenance_garbage(
            client.clone(),
            &HashMap::new(),
            &mut cursor,
            2,
            1,
        )
        .await
        .unwrap();
        assert_eq!(report.shards_deferred, 2);
        assert!(report.deferred_native_lock_protocol);
        assert_eq!(report.shards_scanned, 0);
        assert_eq!(report.commits_deleted, 0);
        assert_eq!(report.objects_scanned, 0);
        assert_eq!(report.objects_deleted, 0);
        assert!(cursor.object_cursors.is_empty());
        last_prefixes.push(cursor.shard_cursor.clone().unwrap());
    }
    assert!(last_prefixes[0] < last_prefixes[1]);
    assert!(last_prefixes[1] < last_prefixes[2]);
    let wrap = lakesoul_datafusion::vector_gc::sweep_vector_maintenance_garbage(
        client.clone(),
        &HashMap::new(),
        &mut cursor,
        2,
        1,
    )
    .await
    .unwrap();
    assert_eq!(wrap.shards_deferred, 2);
    assert!(wrap.deferred_native_lock_protocol);
    assert_eq!(wrap.objects_deleted, 0);
    assert_eq!(
        cursor.shard_cursor.as_deref(),
        Some(enabled_prefixes[1].as_str())
    );
    assert!(cursor.object_cursors.is_empty());
    assert!(balanced_store.get(&eligible_orphan).await.is_ok());
    assert!(disabled_store.get(&disabled_orphan).await.is_ok());
    assert!(legacy_store.get(&legacy_orphan).await.is_ok());
    assert!(malformed_store.get(&malformed_orphan).await.is_ok());

    for info in [&balanced, &legacy, &malformed] {
        client
            .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn low_level_vector_gc_defers_stale_policy_and_unproven_head() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let root = tempfile::tempdir().unwrap();
    let table_path = format!("file://{}", root.path().display());
    let properties = serde_json::json!({
        "vector_maintenance": {"mode": "balanced"},
        "vector_index_columns": [{"column": "vec", "dim": 2, "gc_enabled": true}]
    });
    let info =
        create_table_with_properties(&client, table_path, properties.to_string()).await;
    let prefix =
        publish_proven_generations(&client, &info, "p=1", &["cluster_old.seg"]).await;
    let expected = VectorGcAdmission {
        table_id: &info.table_id,
        table_path: &info.table_path,
        table_properties: &properties,
        column: "vec",
        index_epoch: 0,
    };
    let catalog = client.vector_index_catalog();
    let mut disabled = properties.clone();
    disabled["vector_index_columns"][0]["gc_enabled"] = serde_json::json!(false);
    client
        .update_table_properties(&info.table_id, &disabled.to_string())
        .await
        .unwrap();
    let page = catalog
        .with_vector_gc_cleanup(&prefix, Duration::ZERO, 1, &expected, |_| async {
            panic!("stale policy admitted a deletion callback");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await
        .unwrap();
    assert!(page.is_none());

    client
        .update_table_properties(&info.table_id, &properties.to_string())
        .await
        .unwrap();
    catalog
        .commit(&prefix, b"unproven", &[], CommitMode::Rebuild)
        .await
        .unwrap();
    let page = catalog
        .with_vector_gc_cleanup(&prefix, Duration::ZERO, 1, &expected, |_| async {
            panic!("a superseded proof cannot authorize an unproven head");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await
        .unwrap();
    assert!(page.is_none());
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_vector_shard_sweeps_are_disabled_and_preserve_objects() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let root = tempfile::tempdir().unwrap();
    let table_path = format!("file://{}", root.path().display());
    let info = create_table(&client, table_path).await;
    let prefix =
        publish_proven_generations(&client, &info, "p=0", &["cluster_old.seg"]).await;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let object = Path::from(format!("{prefix}/cluster_old.seg"));
    put(&store, &object).await;
    let catalog = client.vector_index_catalog();
    let keep = |name: &str| name.ends_with(".seg");
    let error = gc_shard_page(
        &store,
        &catalog,
        &prefix,
        Duration::ZERO,
        1,
        &keep,
        None,
        64,
    )
    .await
    .expect_err("direct vector shard page sweep must be refused");
    assert!(
        format!("{error:#}").contains("disabled"),
        "unexpected refusal: {error:#}"
    );
    assert!(
        store.get(&object).await.is_ok(),
        "a refused direct sweep must not delete vector objects"
    );
}
