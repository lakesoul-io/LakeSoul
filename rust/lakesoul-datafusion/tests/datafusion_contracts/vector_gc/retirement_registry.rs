// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Metadata-only regression tests for the durable vector-object retirement
//! registry (`public.vector_gc_object_registry`) and its publication fence.
//!
//! Deliberately no object-store I/O and no grace-clock waiting: retirement now
//! uses candidates whose `superseded_at` already passed `max(grace, 300s)` and
//! writes `retired_at = NOW()` / `delete_after = NOW()`. Tests therefore assert
//! only the durable metadata (`objects_retired`, registry state, publication
//! rejection), not the later delete claim/ACK path.
//!
//! Covered:
//! 1. the provisioned registry and owner-only fences are present; native vector
//!    commits register live rows. A proven retirement leaves a pinned retired
//!    generation alone and retires it after the exact pin is released.
//! 2. a retired filename cannot be resurrected via the catalog (new source
//!    proof, expected current) nor by an old-binary direct `index_commit`
//!    INSERT; the registry tombstone remains.
//! 3. a RepeatableRead publisher that read the registry before retirement also
//!    fails closed (serialization/retired), never succeeding by a negative
//!    lookup.
//! 4. registry tombstones are immutable (no DELETE, no identity change, no
//!    clearing `retired_at`); live rows/current publications are unaffected;
//!    policy/path changes and unproven heads make retirement defer with `None`.

use std::sync::Arc;
use std::time::Duration;

use lakesoul_common::IndexKind;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexSourcePublication, VectorGcAdmission, VectorObjectRetirementBatch,
    VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;
use serde_json::{Value, json};

use super::{create_table_with_properties, publish_proven_generations, segment};

const LEGAL_OLD: &str = "cluster_0000_0001_old.seg";
const LEGAL_ADMISSION_OLD: &str = "cluster_0000_0002_admission_old.seg";
const LEGAL_UNPROVEN_OLD: &str = "cluster_0000_0003_unproven.seg";
const LEGAL_NEW_LIVE: &str = "cluster_0000_0004_new_live.seg";

async fn assert_registry_provisioned(client: &MetaDataClientRef) {
    let pool = client.pooled_client().lock().await.clone();
    let conn = pool.get(QueryType::RW).await.expect("metadata connection");
    let row = conn
        .query_one(
            "select registry.relowner = native.relowner,
                    not exists (
                        select 1 from pg_catalog.aclexplode(registry.relacl) acl
                        where acl.grantee = 0
                    ),
                    (select count(*) from pg_catalog.pg_roles role
                     where role.rolname in ('base_super_admin_role', 'base_admin_role', 'base_user_role')),
                    not exists (
                        select 1 from pg_catalog.pg_roles role
                        cross join unnest(array['SELECT', 'INSERT', 'UPDATE', 'DELETE',
                                               'TRUNCATE', 'REFERENCES', 'TRIGGER']) privilege
                        where role.rolname in ('base_super_admin_role', 'base_admin_role', 'base_user_role')
                          and pg_catalog.has_table_privilege(role.oid, registry.oid, privilege)
                    ),
                    (select count(*) from pg_catalog.pg_trigger trigger
                     join pg_catalog.pg_proc func on func.oid = trigger.tgfoid
                     join pg_catalog.pg_namespace ns on ns.oid = func.pronamespace
                     where not trigger.tgisinternal and trigger.tgenabled = 'O'
                       and func.prosecdef and func.proowner = native.relowner and ns.nspname = 'public'
                       and (trigger.tgrelid, trigger.tgname, func.proname) in (
                           ('public.index_commit'::regclass, 'vector_gc_register_commit_refs', 'vector_gc_commit_guard'),
                           ('public.index_lease'::regclass, 'vector_gc_index_lease_fence', 'vector_gc_lease_guard'),
                           (registry.oid, 'vector_gc_registry_lifecycle', 'vector_gc_registry_guard')
                       ))
             from pg_catalog.pg_class registry, pg_catalog.pg_class native
             where registry.oid = 'public.vector_gc_object_registry'::regclass
               and native.oid = 'public.table_info'::regclass",
            &[],
        )
        .await
        .expect("the metadata init scripts must provision the GC registry");
    assert!(
        row.get::<_, bool>(0),
        "registry must share the metadata owner"
    );
    assert!(row.get::<_, bool>(1), "PUBLIC must not access the registry");
    assert_eq!(row.get::<_, i64>(2), 3, "run the metadata RBAC initializer");
    assert!(
        row.get::<_, bool>(3),
        "tenant roles must not access the registry"
    );
    assert_eq!(
        row.get::<_, i64>(4),
        3,
        "all three owner fences must be installed"
    );
}

fn balanced_properties() -> String {
    json!({"vector_maintenance": {"mode": "balanced"}}).to_string()
}

fn properties_of(info: &TableInfo) -> Value {
    serde_json::from_str(&info.properties).expect("table properties are JSON")
}

fn admission<'a>(info: &'a TableInfo, properties: &'a Value) -> VectorGcAdmission<'a> {
    VectorGcAdmission {
        table_id: &info.table_id,
        table_path: &info.table_path,
        table_properties: properties,
        column: "vec",
        index_epoch: 0,
    }
}

fn local_table_path(root: &std::path::Path, label: &str) -> String {
    root.join(format!(
        "retirement-{label}-{}",
        uuid::Uuid::new_v4().simple()
    ))
    .to_string_lossy()
    .into_owned()
}

async fn retire(
    client: &MetaDataClientRef,
    prefix: &str,
    expected: &VectorGcAdmission<'_>,
    grace_secs: u64,
) -> lakesoul_metadata::Result<Option<VectorObjectRetirementBatch>> {
    client
        .vector_index_catalog()
        .retire_vector_objects(
            prefix,
            expected,
            Duration::from_secs(grace_secs),
            1,
            256,
            Duration::from_secs(30),
        )
        .await
}

async fn shard_rows(client: &MetaDataClientRef, prefix: &str) -> Vec<(i64, i64, i64)> {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    pool.query(
        "select c.commit_id, c.generation, c.version from index_commit c \
         join index_shard s on s.shard_id = c.shard_id \
         where s.kind = 'vector' and s.index_prefix = $1 \
         order by c.generation, c.version",
        QueryType::RW,
        &[&prefix],
    )
    .await
    .expect("read vector commits")
    .into_iter()
    .map(|row| (row.get(0), row.get(1), row.get(2)))
    .collect()
}

/// Age only this shard's retired generation rows so the retirement API admits
/// them without waiting for wall-clock grace. The current head stays fresh.
async fn supersede_old_generations(client: &MetaDataClientRef, prefix: &str) {
    let rows = shard_rows(client, prefix).await;
    let current_generation = rows
        .iter()
        .map(|(_, generation, _)| *generation)
        .max()
        .expect("at least one vector commit");
    let old = rows
        .iter()
        .filter(|(_, generation, _)| *generation < current_generation)
        .max_by_key(|(_, generation, version)| (*generation, *version))
        .copied()
        .expect("retired generation is present");
    let pool = client.pooled_client().lock().await.clone();
    let owned_prefix = prefix.to_owned();
    let updated = pool
        .execute(
            "update index_commit set superseded_at = \
             clock_timestamp() - interval '7200 seconds' \
             where shard_id = (select shard_id from index_shard \
                               where kind = 'vector' and index_prefix = $1) \
               and generation = $2",
            QueryType::RW,
            &[&owned_prefix, &old.1],
        )
        .await
        .expect("age retired generation rows");
    assert!(updated >= 1, "retired generation must own commit rows");
}

/// Registry state as `(retired, delete_after_present)`.
async fn registry_state(
    client: &MetaDataClientRef,
    prefix: &str,
    filename: &str,
) -> Option<(bool, bool)> {
    let pool = client.pooled_client().lock().await.clone();
    let prefix = prefix.to_owned();
    let filename = filename.to_owned();
    pool.query_opt(
        "select retired_at is not null, delete_after is not null \
         from public.vector_gc_object_registry \
         where index_prefix = $1 and filename = $2",
        QueryType::RW,
        &[&prefix, &filename],
    )
    .await
    .expect("read registry state")
    .map(|row| (row.get(0), row.get(1)))
}

/// First proven generation only; returns the commit while it is still head so
/// the test can pin it before publishing the next proven generation.
async fn publish_first_proven_generation(
    client: &MetaDataClientRef,
    info: &TableInfo,
    retired: &[&str],
) -> (String, i64, (u64, u64), IndexSourceSnapshot) {
    let partition = "p=0";
    let data_path = format!("{}/{partition}/part-gc_0.vortex", info.table_path);
    client
        .commit_data_files(
            &info.table_name,
            &info.table_namespace,
            vec![DataFileInfo {
                partition_desc: partition.to_owned(),
                path: data_path.clone(),
                file_op: "add".into(),
                size: 1,
                file_exist_cols: "id,vec".into(),
                ..Default::default()
            }],
        )
        .await
        .expect("commit first data file");
    let snapshot = client
        .vector_batch_metadata(&info.table_id)
        .await
        .expect("read vector snapshot")
        .expect("table snapshot");
    let proof = IndexSourceSnapshot::capture(
        &snapshot,
        &[canonical_source_path(&data_path).expect("canonical source path")],
        IndexSourceCapture {
            partition_desc: partition.to_owned(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: 0,
            schema_identity: "retirement-test-schema".into(),
            codebook_id: "retirement-test-codebook".into(),
            visibility_complete: true,
        },
    )
    .expect("capture source proof");
    let prefix =
        canonical_index_prefix(&info.table_path, partition, 0, IndexKind::Vector, "vec")
            .expect("canonical prefix");
    let catalog = client.vector_index_catalog();
    let segments: Vec<VectorSegmentEntry> =
        retired.iter().map(|name| segment(name)).collect();
    let commit = catalog
        .commit_with_source(
            &prefix,
            b"header",
            &segments,
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (0, 0),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .expect("first proven generation");
    (
        prefix,
        commit.commit_id,
        (commit.generation, commit.version),
        proof,
    )
}

async fn publish_current_proven_generation(
    client: &MetaDataClientRef,
    prefix: &str,
    expected: (u64, u64),
    proof: &IndexSourceSnapshot,
) {
    client
        .vector_index_catalog()
        .commit_with_source(
            prefix,
            b"header",
            &[segment("cluster_current.seg")],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected,
                mutation_head: None,
                mutation_records: 0,
                source: proof,
            },
        )
        .await
        .expect("current proven generation");
}

async fn drop_table(client: &MetaDataClientRef, info: &TableInfo) {
    client
        .delete_table_by_table_id_cascade(&info.table_id, &info.table_path)
        .await
        .expect("drop fixture table");
}

// ---------------------------------------------------------------------------
// 1. Provisioning, live registration and retirement with pin release.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provisioned_registry_registers_live_objects_and_pin_release_retires_once() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    assert_registry_provisioned(&client).await;

    let root = tempfile::tempdir().expect("temp fixture root");
    let properties = balanced_properties();
    let info = create_table_with_properties(
        &client,
        local_table_path(root.path(), "pin"),
        properties.clone(),
    )
    .await;
    let props = properties_of(&info);
    let expected = admission(&info, &props);

    let (prefix, old_commit, old_expected, proof) =
        publish_first_proven_generation(&client, &info, &[LEGAL_OLD]).await;
    // Native vector publication registered both filenames as live rows.
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((false, false))
    );

    let catalog = client.vector_index_catalog();
    let pin = catalog
        .acquire_pinned_read_views(&[(prefix.clone(), old_commit)], "retirement-registry")
        .await
        .expect("pin the first proven generation while it is head");
    publish_current_proven_generation(&client, &prefix, old_expected, &proof).await;
    assert_eq!(
        registry_state(&client, &prefix, "cluster_current.seg").await,
        Some((false, false))
    );
    supersede_old_generations(&client, &prefix).await;

    // The exact pin protects the retired generation: no retired intent.
    let pinned = retire(&client, &prefix, &expected, 300)
        .await
        .expect("pinned retirement is admitted")
        .expect("registry is installed");
    assert_eq!(pinned.objects_retired, 0);
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((false, false)),
        "a pinned retired generation must not be tombstoned"
    );

    pin.release().await.expect("release retired pin");
    let released = retire(&client, &prefix, &expected, 300)
        .await
        .expect("released retirement is admitted")
        .expect("registry is installed");
    assert_eq!(
        released.objects_retired, 1,
        "exactly the retired filename is tombstoned"
    );
    // delete_after is written by the retirement transaction; the test only
    // checks the durable tombstone (the later claim/ACK path is parent-owned).
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((true, true))
    );

    drop_table(&client, &info).await;
}

// ---------------------------------------------------------------------------
// 2. Catalog and old-binary SQL cannot resurrect a retired filename.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_filename_cannot_resurrect_via_catalog_or_legacy_sql() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    assert_registry_provisioned(&client).await;

    let root = tempfile::tempdir().expect("temp fixture root");
    let properties = balanced_properties();
    let info = create_table_with_properties(
        &client,
        local_table_path(root.path(), "resurrect"),
        properties.clone(),
    )
    .await;
    let props = properties_of(&info);
    let expected = admission(&info, &props);
    let prefix = publish_proven_generations(&client, &info, "p=0", &[LEGAL_OLD]).await;
    supersede_old_generations(&client, &prefix).await;
    let retired = retire(&client, &prefix, &expected, 300)
        .await
        .expect("retirement admitted")
        .expect("registry installed");
    assert_eq!(retired.objects_retired, 1);

    let catalog = client.vector_index_catalog();
    let view = catalog
        .resolve(&prefix)
        .await
        .expect("resolve current head")
        .expect("current head");
    let source = catalog.source_store().await;
    let proof = source
        .lookup(view.commit_id)
        .await
        .expect("lookup current source proof")
        .expect("current head carries a source proof");

    // Catalog publication with a fresh source proof and expected=current must
    // be fenced by the durable tombstone, not treated as a brand-new name.
    let catalog_attempt = catalog
        .commit_with_source(
            &prefix,
            b"header",
            &[segment(LEGAL_OLD)],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (view.generation, view.version),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await;
    assert!(
        catalog_attempt.is_err(),
        "catalog publication of a retired filename must fail"
    );

    // Old-binary/raw metadata path: an INSERT into index_commit referencing the
    // retired filename must be rejected by the publication trigger too.
    let payload = json!([{
        "cluster_id": 0,
        "segment_version": 0,
        "filename": LEGAL_OLD,
        "num_vectors": 1,
        "file_size": 3,
        "data_files": [],
        "birth_version": 1
    }]);
    let pool = client.pooled_client().lock().await.clone();
    let direct_attempt = pool
        .query_opt(
            "insert into index_commit (shard_id, generation, version, header, segments) \
             select shard_id, generation + 1, 1, header, $2::jsonb \
             from index_commit where commit_id = $1 returning commit_id",
            QueryType::RW,
            &[&view.commit_id, &payload],
        )
        .await;
    assert!(
        direct_attempt.is_err(),
        "raw index_commit INSERT of a retired filename must fail closed"
    );

    // Neither failure may erase or loosen the tombstone.
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((true, true))
    );
    drop_table(&client, &info).await;
}

// ---------------------------------------------------------------------------
// 3. Stale RepeatableRead publisher cannot win by not seeing the tombstone.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_repeatable_read_snapshot_cannot_resurrect_retired_name() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    assert_registry_provisioned(&client).await;

    let root = tempfile::tempdir().expect("temp fixture root");
    let properties = balanced_properties();
    let info = create_table_with_properties(
        &client,
        local_table_path(root.path(), "repeatable-read"),
        properties.clone(),
    )
    .await;
    let props = properties_of(&info);
    let expected = admission(&info, &props);
    let prefix = publish_proven_generations(&client, &info, "p=0", &[LEGAL_OLD]).await;
    supersede_old_generations(&client, &prefix).await;
    let view = client
        .vector_index_catalog()
        .resolve(&prefix)
        .await
        .expect("resolve current head")
        .expect("current head");

    let payload = json!([{
        "cluster_id": 0,
        "segment_version": 0,
        "filename": LEGAL_OLD,
        "num_vectors": 1,
        "file_size": 3,
        "data_files": [],
        "birth_version": 1
    }]);
    let pool = client.pooled_client().lock().await.clone();
    let old_filename = LEGAL_OLD.to_owned();
    let conn = pool
        .get(QueryType::RW)
        .await
        .expect("reserve stale connection");
    conn.batch_execute("begin isolation level repeatable read")
        .await
        .expect("begin stale RR transaction");
    let live: bool = conn
        .query_one(
            "select retired_at is null from public.vector_gc_object_registry \
             where index_prefix = $1 and filename = $2",
            &[&prefix, &old_filename],
        )
        .await
        .expect("read live registry row under RR")
        .get(0);
    assert!(live, "publisher snapshot must start from a live row");

    // The GC mark commits on another connection while the publisher's snapshot
    // still sees the old live row.
    let retired = retire(&client, &prefix, &expected, 300)
        .await
        .expect("retirement admitted")
        .expect("registry installed");
    assert_eq!(retired.objects_retired, 1);

    let stale_insert = conn
        .query_opt(
            "insert into index_commit (shard_id, generation, version, header, segments) \
             select shard_id, generation + 1, 1, header, $2::jsonb \
             from index_commit where commit_id = $1 returning commit_id",
            &[&view.commit_id, &payload],
        )
        .await;
    assert!(
        stale_insert.is_err(),
        "a stale RR publisher must fail (serialization/retired), not succeed"
    );
    let _ = conn.batch_execute("rollback").await;
    drop(conn);

    // The tombstone survives and no stale generation was published.
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((true, true))
    );
    let current_generation = i64::try_from(view.generation).expect("generation fits");
    let rows = pool
        .query(
            "select count(*) from index_commit c join index_shard s \
             on s.shard_id = c.shard_id \
             where s.kind = 'vector' and s.index_prefix = $1 and c.generation > $2",
            QueryType::RW,
            &[&prefix, &current_generation],
        )
        .await
        .expect("count newer commits");
    assert_eq!(rows[0].get::<_, i64>(0), 0);
    drop_table(&client, &info).await;
}

// ---------------------------------------------------------------------------
// 4. Tombstone immutability, live rows unaffected, conservative deferrals.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_tombstone_is_immutable_live_rows_stay_live_and_admission_defers() {
    let client = Arc::new(MetaDataClient::from_env().await.expect("metadata client"));
    assert_registry_provisioned(&client).await;

    let root = tempfile::tempdir().expect("temp fixture root");
    let properties = balanced_properties();
    let info = create_table_with_properties(
        &client,
        local_table_path(root.path(), "tombstone"),
        properties.clone(),
    )
    .await;
    let props = properties_of(&info);
    let expected = admission(&info, &props);
    let prefix = publish_proven_generations(&client, &info, "p=0", &[LEGAL_OLD]).await;
    supersede_old_generations(&client, &prefix).await;
    let retired = retire(&client, &prefix, &expected, 300)
        .await
        .expect("retirement admitted")
        .expect("registry installed");
    assert_eq!(retired.objects_retired, 1);

    let pool = client.pooled_client().lock().await.clone();
    let old_filename = LEGAL_OLD.to_owned();
    // Tombstones are permanent: no row deletion, no identity move, no
    // un-retire, and no prefix move.
    assert!(
        pool.execute(
            "delete from public.vector_gc_object_registry \
             where index_prefix = $1 and filename = $2",
            QueryType::RW,
            &[&prefix, &old_filename],
        )
        .await
        .is_err(),
        "registry rows are permanent tombstones"
    );
    assert!(
        pool.execute(
            "update public.vector_gc_object_registry \
             set filename = filename || '.moved' \
             where index_prefix = $1 and filename = $2",
            QueryType::RW,
            &[&prefix, &old_filename],
        )
        .await
        .is_err(),
        "registry identity is immutable"
    );
    assert!(
        pool.execute(
            "update public.vector_gc_object_registry \
             set index_prefix = index_prefix || '/moved' \
             where index_prefix = $1 and filename = $2",
            QueryType::RW,
            &[&prefix, &old_filename],
        )
        .await
        .is_err(),
        "registry prefix identity is immutable"
    );
    assert!(
        pool.execute(
            "update public.vector_gc_object_registry set retired_at = null \
             where index_prefix = $1 and filename = $2",
            QueryType::RW,
            &[&prefix, &old_filename],
        )
        .await
        .is_err(),
        "a retired object cannot become live again"
    );
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_OLD).await,
        Some((true, true)),
        "failed lifecycle mutations must leave the tombstone intact"
    );

    // An unrelated current publication stays live even though the retired
    // tombstone exists in the same prefix.
    let catalog = client.vector_index_catalog();
    let view = catalog
        .resolve(&prefix)
        .await
        .expect("resolve current head")
        .expect("current head");
    let source = catalog.source_store().await;
    let proof = source
        .lookup(view.commit_id)
        .await
        .expect("lookup current source proof")
        .expect("current head carries a source proof");
    catalog
        .commit_with_source(
            &prefix,
            b"header",
            &[segment(LEGAL_NEW_LIVE)],
            IndexSourcePublication {
                mode: CommitMode::Rebuild,
                expected: (view.generation, view.version),
                mutation_head: None,
                mutation_records: 0,
                source: &proof,
            },
        )
        .await
        .expect("a new filename publishes while the tombstone remains");
    assert_eq!(
        registry_state(&client, &prefix, LEGAL_NEW_LIVE).await,
        Some((false, false))
    );
    drop_table(&client, &info).await;

    // Conservative deferral: changed policy, changed table/path identity and an
    // unproven head all return None instead of inventing retirement authority.
    let admission_table = create_table_with_properties(
        &client,
        local_table_path(root.path(), "admission"),
        properties.clone(),
    )
    .await;
    let admission_props = properties_of(&admission_table);
    let admission_prefix = publish_proven_generations(
        &client,
        &admission_table,
        "p=0",
        &[LEGAL_ADMISSION_OLD],
    )
    .await;
    supersede_old_generations(&client, &admission_prefix).await;
    let mut changed_policy = admission_props.clone();
    changed_policy["vector_maintenance"] = json!({"mode": "deferred"});
    let changed_policy_admission = VectorGcAdmission {
        table_properties: &changed_policy,
        ..admission(&admission_table, &admission_props)
    };
    assert!(
        retire(&client, &admission_prefix, &changed_policy_admission, 300)
            .await
            .expect("changed-policy retirement is a clean deferral")
            .is_none(),
        "a changed policy cannot authorize retirement"
    );
    let changed_path_admission = VectorGcAdmission {
        table_path: "/definitely/not/the/configured/table",
        ..admission(&admission_table, &admission_props)
    };
    assert!(
        retire(&client, &admission_prefix, &changed_path_admission, 300)
            .await
            .expect("changed-path retirement is a clean deferral")
            .is_none(),
        "a changed owner path cannot authorize retirement"
    );
    assert_eq!(
        registry_state(&client, &admission_prefix, LEGAL_ADMISSION_OLD).await,
        Some((false, false)),
        "deferrals must not tombstone a live row"
    );
    drop_table(&client, &admission_table).await;

    let unproven = create_table_with_properties(
        &client,
        local_table_path(root.path(), "unproven"),
        properties,
    )
    .await;
    let unproven_props = properties_of(&unproven);
    let unproven_prefix =
        canonical_index_prefix(&unproven.table_path, "p=0", 0, IndexKind::Vector, "vec")
            .expect("unproven prefix");
    let unproven_catalog = client.vector_index_catalog();
    unproven_catalog
        .commit(
            &unproven_prefix,
            b"unproven-old",
            &[segment(LEGAL_UNPROVEN_OLD)],
            CommitMode::Rebuild,
        )
        .await
        .expect("unproven retired commit");
    unproven_catalog
        .commit(
            &unproven_prefix,
            b"unproven-head",
            &[segment("cluster_current.seg")],
            CommitMode::Rebuild,
        )
        .await
        .expect("unproven head commit");
    let unproven_admission = admission(&unproven, &unproven_props);
    assert!(
        retire(&client, &unproven_prefix, &unproven_admission, 300)
            .await
            .expect("unproven retirement is a clean deferral")
            .is_none(),
        "an unproven head cannot authorize retirement"
    );
    drop_table(&client, &unproven).await;
}
