// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! `DROP VECTOR INDEX` cleanup is registered in the durable GC registry and
//! fenced at the database layer:
//!
//! 1. Inline/retry drop cleanup retires every object of the dropped prefix
//!    (including staging, mutation and selector sidecars) and acknowledges the
//!    deletion; live queue/publication state is untouched.
//! 2. While the drop tombstone exists no publication may enter the prefix, not
//!    even with an object name the registry has never seen.
//! 3. After the drop tombstone is cleared (declaration kept or re-declared), a
//!    stale publisher still cannot reference a deleted object by its old
//!    segment name or by a packed byte-range reference.

use std::sync::Arc;

use lakesoul_metadata::index_catalog::VectorGcAdmissionOwner;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;
use serde_json::json;

use super::*;

const OLD_SEGMENT: &str = "cluster_0000_0001_drop_old.seg";
const CURRENT_SEGMENT: &str = "cluster_current.seg";
const PACK_OBJECT: &str = "pack_drop_dead.seg";
const STAGED_OBJECT: &str = "_builds/token/pack_drop_dead.seg";
const MUTATION_OBJECT: &str = "_mutations/drop-mutation.json";
const LATE_OBJECT: &str = "_late/orphan.bin";

fn drop_table_path(root: &std::path::Path, label: &str) -> String {
    root.join(format!(
        "drop-registry-{label}-{}",
        uuid::Uuid::new_v4().simple()
    ))
    .to_string_lossy()
    .into_owned()
}

async fn drop_table(client: &MetaDataClientRef, info: &TableInfo) {
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .expect("drop fixture table");
}

fn drop_owner(info: &TableInfo, prefix: &str) -> VectorGcAdmissionOwner {
    let properties = serde_json::from_str(&info.properties).unwrap_or_else(|_| json!({}));
    let column = prefix
        .split_once("/_vector_index/")
        .and_then(|(_, rest)| rest.split('/').next())
        .unwrap_or("vec")
        .to_owned();
    VectorGcAdmissionOwner {
        table_id: info.table_id.clone(),
        table_path: info.table_path.clone(),
        table_properties: properties,
        column,
        index_epoch: 0,
    }
}

/// Registry tombstone state plus the audit fields filled by drop cleanup.
async fn registry_row(
    client: &MetaDataClientRef,
    prefix: &str,
    filename: &str,
) -> Option<(bool, bool, Option<String>, Option<String>)> {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    let filename = filename.to_owned();
    pool.query_opt(
        "select retired_at is not null, deleted_at is not null, \
                owner_table_id, owner_column \
         from public.vector_gc_object_registry \
         where index_prefix = $1 and filename = $2",
        QueryType::RW,
        &[&prefix, &filename],
    )
    .await
    .expect("read registry row")
    .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
}

async fn live_rows(client: &MetaDataClientRef, prefix: &str) -> i64 {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    pool.query_opt(
        "select count(*) from public.vector_gc_object_registry \
         where index_prefix = $1 and retired_at is null",
        QueryType::RW,
        &[&prefix],
    )
    .await
    .expect("count live registry rows")
    .expect("count row")
    .get(0)
}

async fn retired_undeleted_rows(client: &MetaDataClientRef, prefix: &str) -> i64 {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    pool.query_opt(
        "select count(*) from public.vector_gc_object_registry \
         where index_prefix = $1 and retired_at is not null and deleted_at is null",
        QueryType::RW,
        &[&prefix],
    )
    .await
    .expect("count retired registry rows")
    .expect("count row")
    .get(0)
}

async fn head_commit(client: &MetaDataClientRef, prefix: &str) -> i64 {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    pool.query_opt(
        "select c.commit_id from index_commit c \
         join index_shard s on s.shard_id = c.shard_id \
         where s.kind = 'vector' and s.index_prefix = $1 \
         order by c.generation desc, c.version desc limit 1",
        QueryType::RW,
        &[&prefix],
    )
    .await
    .expect("read vector head commit")
    .expect("head commit row")
    .get(0)
}

async fn retired_at(client: &MetaDataClientRef, prefix: &str, filename: &str) -> String {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    let filename = filename.to_owned();
    pool.query_opt(
        "select retired_at::text from public.vector_gc_object_registry \
         where index_prefix = $1 and filename = $2",
        QueryType::RW,
        &[&prefix, &filename],
    )
    .await
    .expect("read retired_at")
    .expect("retired_at row")
    .get(0)
}

/// Old-binary/raw metadata path: INSERT an index_commit row that references
/// exactly `filename`, without the catalog's application-level tombstone check.
async fn raw_publish(
    client: &MetaDataClientRef,
    prefix: &str,
    filename: &str,
) -> Result<i64, String> {
    let head = head_commit(client, prefix).await;
    let payload = json!([{
        "cluster_id": 0,
        "segment_version": 0,
        "filename": filename,
        "num_vectors": 1,
        "file_size": 4,
        "data_files": [],
        "birth_version": 1
    }]);
    let pool = client.pooled_client().lock().await.clone();
    pool.query_opt(
        "insert into index_commit (shard_id, generation, version, header, segments) \
         select shard_id, generation + 1, 1, header, $2::jsonb \
         from index_commit where commit_id = $1 returning commit_id",
        QueryType::RW,
        &[&head, &payload],
    )
    .await
    .map(|row| row.expect("insert returns a row").get(0))
    .map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_registration_tombstones_objects_and_fences_publication() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let info = create_table_with_properties(
        &client,
        drop_table_path(root.path(), "drop-registry"),
        "{}".to_string(),
    )
    .await;
    let prefix = publish_proven_generations(&client, &info, "p=0", &[OLD_SEGMENT]).await;
    let owner = drop_owner(&info, &prefix);
    let catalog = client.vector_index_catalog();

    // Publication registered live object rows for both proven generations.
    assert_eq!(live_rows(&client, &prefix).await, 2);
    assert_eq!(
        registry_row(&client, &prefix, OLD_SEGMENT).await,
        Some((false, false, None, None))
    );
    assert_eq!(
        registry_row(&client, &prefix, CURRENT_SEGMENT).await,
        Some((false, false, None, None))
    );

    // Cleanup registration requires a real drop tombstone: a registration
    // without one is refused and must not retire a live publication row.
    let objects = [
        (PACK_OBJECT.to_owned(), 10u64),
        (STAGED_OBJECT.to_owned(), 10u64),
        (MUTATION_OBJECT.to_owned(), 7u64),
    ];
    assert!(
        catalog
            .register_dropped_vector_objects(&prefix, &owner, &objects)
            .await
            .is_err(),
        "registration without a drop tombstone must be rejected"
    );
    assert_eq!(live_rows(&client, &prefix).await, 2);
    assert_eq!(
        registry_row(&client, &prefix, OLD_SEGMENT).await,
        Some((false, false, None, None))
    );

    catalog
        .mark_dropped_for_job(
            &prefix,
            "drop_vector_index",
            uuid::Uuid::new_v4(),
            "tombstoned",
        )
        .await
        .expect("install drop tombstone");

    // The production drop flow registers the listed objects, including
    // never-published sidecars, and retires the live commit rows as well.
    catalog
        .register_dropped_vector_objects(&prefix, &owner, &objects)
        .await
        .expect("register dropped objects");
    assert_eq!(live_rows(&client, &prefix).await, 0);
    assert_eq!(retired_undeleted_rows(&client, &prefix).await, 5);
    let retired_at_before = retired_at(&client, &prefix, OLD_SEGMENT).await;
    for name in [
        OLD_SEGMENT,
        CURRENT_SEGMENT,
        PACK_OBJECT,
        STAGED_OBJECT,
        MUTATION_OBJECT,
    ] {
        assert_eq!(
            registry_row(&client, &prefix, name).await,
            Some((
                true,
                false,
                Some(info.table_id.clone()),
                Some("vec".to_owned())
            )),
            "{name} must carry a retired tombstone with owner evidence"
        );
    }
    // Idempotent registration must not move an already-retired timestamp.
    catalog
        .register_dropped_vector_objects(&prefix, &owner, &objects)
        .await
        .expect("repeat registration");
    assert_eq!(
        retired_at_before,
        retired_at(&client, &prefix, OLD_SEGMENT).await
    );

    // DB-level prefix fence: a dropped prefix rejects any publication, even a
    // name the registry has never seen.
    let dropped_error = raw_publish(&client, &prefix, "cluster_never_seen.seg")
        .await
        .expect_err("publication into a dropped prefix must fail");
    assert!(
        dropped_error.contains("dropped vector index prefix"),
        "unexpected dropped-prefix error: {dropped_error}"
    );

    // The sweep also saw an object created after the registration listing; the
    // ACK phase records it as a deleted tombstone too.
    let late = [(LATE_OBJECT.to_owned(), 3u64)];
    catalog
        .finish_dropped_vector_objects(&prefix, &owner, &late)
        .await
        .expect("acknowledge dropped objects");
    assert_eq!(retired_undeleted_rows(&client, &prefix).await, 0);
    assert_eq!(
        registry_row(&client, &prefix, LATE_OBJECT).await,
        Some((
            true,
            true,
            Some(info.table_id.clone()),
            Some("vec".to_owned())
        ))
    );
    for name in [
        OLD_SEGMENT,
        CURRENT_SEGMENT,
        PACK_OBJECT,
        STAGED_OBJECT,
        MUTATION_OBJECT,
    ] {
        assert_eq!(
            registry_row(&client, &prefix, name)
                .await
                .map(|(retired, deleted, _, _)| (retired, deleted)),
            Some((true, true)),
            "{name} must be acknowledged as deleted"
        );
    }

    // Release the tombstone the way a declaration-preserving drop or an
    // explicit re-declare does. The registry tombstones still fence the names.
    catalog
        .clear_dropped(&prefix)
        .await
        .expect("clear tombstone");
    for (label, filename) in [
        ("plain segment", OLD_SEGMENT),
        ("packed byte-range reference", "pack_drop_dead.seg#0:10"),
        ("staging sidecar", STAGED_OBJECT),
        ("sweep-only object", LATE_OBJECT),
    ] {
        let error = raw_publish(&client, &prefix, filename)
            .await
            .expect_err("a deleted object name must stay fenced");
        assert!(
            error.contains("retired object that cannot be resurrected"),
            "{label} resurrection error: {error}"
        );
    }

    // A fresh object name remains publishable after the tombstone is cleared.
    let fresh = raw_publish(&client, &prefix, "cluster_fresh_after_drop.seg")
        .await
        .expect("a fresh object name must not be blocked");
    assert!(fresh > 0);

    drop_table(&client, &info).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_deleted_objects_tombstones_only_listed_names() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let info = create_table_with_properties(
        &client,
        drop_table_path(root.path(), "record-deleted"),
        "{}".to_string(),
    )
    .await;
    let prefix = publish_proven_generations(&client, &info, "p=0", &[OLD_SEGMENT]).await;
    let owner = drop_owner(&info, &prefix);
    let catalog = client.vector_index_catalog();
    assert_eq!(live_rows(&client, &prefix).await, 2);

    // Record deletions of one live object and one never-published object.
    let recorded = catalog
        .record_deleted_vector_objects(
            &prefix,
            Some(&owner),
            &[
                (PACK_OBJECT.to_owned(), 10u64),
                (OLD_SEGMENT.to_owned(), 4u64),
            ],
        )
        .await
        .expect("record deleted objects");
    assert_eq!(recorded, 2);
    assert_eq!(
        registry_row(&client, &prefix, OLD_SEGMENT).await,
        Some((
            true,
            true,
            Some(info.table_id.clone()),
            Some("vec".to_owned())
        )),
        "a listed live row must become a retired+deleted tombstone"
    );
    assert_eq!(
        registry_row(&client, &prefix, PACK_OBJECT).await,
        Some((
            true,
            true,
            Some(info.table_id.clone()),
            Some("vec".to_owned())
        )),
        "a never-published object gets a retired+deleted tombstone"
    );
    assert_eq!(
        registry_row(&client, &prefix, CURRENT_SEGMENT).await,
        Some((false, false, None, None)),
        "unlisted live rows must stay live"
    );

    // Invalid keys are rejected before any row is written.
    assert!(
        catalog
            .record_deleted_vector_objects(
                &prefix,
                None,
                &[("../escape".to_owned(), 1u64)],
            )
            .await
            .is_err(),
        "unsafe object names must be rejected"
    );

    // Repeating the call is idempotent and preserves the existing tombstones.
    let before = retired_at(&client, &prefix, OLD_SEGMENT).await;
    catalog
        .record_deleted_vector_objects(
            &prefix,
            Some(&owner),
            &[
                (PACK_OBJECT.to_owned(), 10u64),
                (OLD_SEGMENT.to_owned(), 4u64),
            ],
        )
        .await
        .expect("repeat record");
    assert_eq!(before, retired_at(&client, &prefix, OLD_SEGMENT).await);

    drop_table(&client, &info).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_drop_retires_registry_rows_and_keeps_siblings() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let root = tempfile::tempdir().expect("temp fixture root");
    let dropped = create_table_with_properties(
        &client,
        drop_table_path(root.path(), "table-drop"),
        "{}".to_string(),
    )
    .await;
    let sibling = create_table_with_properties(
        &client,
        drop_table_path(root.path(), "table-drop-sibling"),
        "{}".to_string(),
    )
    .await;
    let dropped_prefix =
        publish_proven_generations(&client, &dropped, "p=0", &[OLD_SEGMENT]).await;
    let sibling_prefix =
        publish_proven_generations(&client, &sibling, "p=0", &[OLD_SEGMENT]).await;
    assert_eq!(live_rows(&client, &dropped_prefix).await, 2);
    assert_eq!(live_rows(&client, &sibling_prefix).await, 2);

    client
        .delete_table_by_table_info_cascade(&dropped)
        .await
        .expect("drop table");

    // The dropped table's vector registry rows are closed in the same
    // metadata transaction (no live rows, all retired and acknowledged).
    assert_eq!(live_rows(&client, &dropped_prefix).await, 0);
    for name in [OLD_SEGMENT, CURRENT_SEGMENT] {
        assert_eq!(
            registry_row(&client, &dropped_prefix, name)
                .await
                .map(|(retired, deleted, _, _)| (retired, deleted)),
            Some((true, true)),
            "{name} must be retired and acknowledged by the table drop"
        );
    }
    // A sibling table at another path is untouched.
    assert_eq!(live_rows(&client, &sibling_prefix).await, 2);

    drop_table(&client, &sibling).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_table_drop_retires_registry_without_registry_privileges() {
    // DROP TABLE runs in the tenant session (e.g. Flink/Spark RBAC tests and
    // multi-tenant deployments), while the GC registry is owner-only. The
    // SECURITY DEFINER delete trigger on table_info must close the ledger
    // without granting the tenant any registry privilege.
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    let pool = client.pooled_client().lock().await.clone();
    let superuser: bool = pool
        .query(
            "select rolsuper from pg_catalog.pg_roles where rolname = current_user",
            QueryType::RW,
            &[],
        )
        .await
        .expect("read current role")[0]
        .get(0);
    if !superuser {
        eprintln!("skipping tenant drop trigger test: current role is not a superuser");
        return;
    }

    let root = tempfile::tempdir().expect("temp fixture root");
    let info = create_table_with_properties(
        &client,
        drop_table_path(root.path(), "tenant-drop"),
        "{}".to_string(),
    )
    .await;
    let prefix = publish_proven_generations(&client, &info, "p=0", &[OLD_SEGMENT]).await;
    assert_eq!(live_rows(&client, &prefix).await, 2);

    let role = format!("vector_drop_probe_{}", uuid::Uuid::new_v4().simple());
    pool.batch_execute(
        &format!(
            "create role {role} nologin bypassrls; \
             grant usage on schema public to {role}; \
             grant select, delete on public.table_info to {role};"
        ),
        QueryType::RW,
    )
    .await
    .expect("create probe role");
    let can_touch_registry: bool = pool
        .query_opt(
            "select has_table_privilege($1, 'public.vector_gc_object_registry', 'UPDATE')",
            QueryType::RW,
            &[&role],
        )
        .await
        .expect("check registry privilege")
        .expect("privilege row")
        .get(0);
    assert!(
        !can_touch_registry,
        "probe tenant must not have update privilege on the owner-only registry"
    );

    let mut conn = pool.get(QueryType::RW).await.expect("probe connection");
    let tx = conn.transaction().await.expect("probe transaction");
    tx.batch_execute(&format!("set local role {role}"))
        .await
        .expect("assume probe tenant");
    tx.execute(
        "delete from public.table_info where table_id = $1",
        &[&info.table_id],
    )
    .await
    .expect("tenant table_info delete must succeed through the definer trigger");
    tx.batch_execute("reset role")
        .await
        .expect("return to owner role");
    let retired: bool = tx
        .query_one(
            "select retired_at is not null and deleted_at is not null \
             from public.vector_gc_object_registry \
             where index_prefix = $1 and filename = $2",
            &[&prefix, &OLD_SEGMENT.to_owned()],
        )
        .await
        .expect("read retired row")
        .get(0);
    assert!(
        retired,
        "tenant table drop must retire and acknowledge registry rows"
    );
    let live: i64 = tx
        .query_one(
            "select count(*) from public.vector_gc_object_registry \
             where left(index_prefix, length($1)) = $1 and retired_at is null",
            &[&format!("{prefix}/")],
        )
        .await
        .expect("count live rows")
        .get(0);
    assert_eq!(live, 0, "no live registry row may survive the tenant drop");
    tx.rollback().await.expect("rollback tenant probe");

    pool.batch_execute(
        &format!(
            "revoke all on public.table_info from {role}; \
             revoke all on schema public from {role}; \
             drop role {role};"
        ),
        QueryType::RW,
    )
    .await
    .expect("drop probe role");
    drop_table(&client, &info).await;
}
