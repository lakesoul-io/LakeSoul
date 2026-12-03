// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Metadata RLS for time-travel, index and PostgreSQL front-end tables.
//!
//! These tables live in `public`/`pg` and are granted to `base_user_role`, so
//! a direct metadata client must still be limited to the tables and
//! namespaces its ACL exposes. The pg-wire service connects as the table owner
//! and bypasses RLS.

use lakesoul_metadata::{
    MetaDataClient, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, PooledClient, QueryType,
    pg_config_from_env,
};
use lakesoul_metadata_proto::entity::{Namespace, TableInfo};
use tokio_postgres::error::SqlState;

fn unique(tag: &str) -> String {
    format!("rls_{tag}_{}", uuid::Uuid::new_v4().simple())
}

async fn create_table(
    client: &MetaDataClient,
    namespace: &str,
    name: &str,
    domain: &str,
    creator: &str,
) -> String {
    let table_id = format!("table_{}", uuid::Uuid::new_v4().simple());
    client
        .create_table(TableInfo {
            table_id: table_id.clone(),
            table_name: name.to_string(),
            table_namespace: namespace.to_string(),
            table_path: format!("file:///tmp/{name}"),
            table_schema: "[]".to_string(),
            table_schema_arrow_ipc: Vec::new(),
            table_schema_arrow_ipc_json_hash: String::new(),
            properties: "{}".to_string(),
            partitions: ";".to_string(),
            domain: domain.to_string(),
            creator: creator.to_string(),
            pg_schema: "public".to_string(),
        })
        .await
        .expect("create metadata table");
    table_id
}

#[tokio::test]
async fn snapshot_index_and_pg_tables_follow_table_privilege() {
    let admin = MetaDataClient::from_env()
        .await
        .expect("metadata client from env");
    let pool = PooledClient::try_new(
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)
            .expect("metadata configuration"),
        None,
    )
    .await
    .expect("metadata pool");

    let installed: bool = pool
        .query(
            "select (select relrowsecurity from pg_class
                     where oid = 'table_snapshot'::regclass)
                    and to_regprocedure(
                        'lakesoul_index_prefix_table_id(text)'
                    ) is not null",
            QueryType::RW,
            &[],
        )
        .await
        .expect("read RLS installation state")[0]
        .get(0);
    if !installed {
        eprintln!("skipping metadata RLS test: RLS is not installed");
        return;
    }

    let can_create_role: bool = pool
        .query(
            "select rolcreaterole or rolsuper from pg_roles
             where rolname = current_user",
            QueryType::RW,
            &[],
        )
        .await
        .expect("read current role")[0]
        .get(0);
    if !can_create_role {
        eprintln!("skipping metadata RLS test: current role cannot create roles");
        return;
    }

    let owner: String = pool
        .query("select current_user", QueryType::RW, &[])
        .await
        .expect("current user")[0]
        .get(0);
    let owner = owner.replace('"', "\"\"");
    let domain_a = unique("domain_a");
    let domain_b = unique("domain_b");
    let user = unique("user");
    let ns_a = unique("ns_a");
    let ns_b = unique("ns_b");
    let table_a = unique("ta");
    let table_b = unique("tb");

    pool.batch_execute(
        &format!(
            "create role {domain_a}; \
             create role {user}; \
             grant {domain_a} to {user}; \
             grant {user} to \"{owner}\";"
        ),
        QueryType::RW,
    )
    .await
    .expect("create probe roles");
    pool.batch_execute(
        &format!(
            "grant usage on schema pg to {user}; \
             grant select, insert, update, delete on \
                 table_snapshot, snapshot_commit, table_snapshot_tag, \
                 index_shard, index_commit, index_lease, index_read_lease, \
                 index_drop, pg.views, pg.schemas to {user};"
        ),
        QueryType::RW,
    )
    .await
    .expect("grant probe table privileges");

    admin
        .create_namespace(Namespace {
            namespace: ns_a.clone(),
            properties: "{}".to_string(),
            comment: String::new(),
            domain: domain_a.clone(),
            creator: user.clone(),
        })
        .await
        .expect("create namespace a");
    admin
        .create_namespace(Namespace {
            namespace: ns_b.clone(),
            properties: "{}".to_string(),
            comment: String::new(),
            domain: domain_b.clone(),
            creator: "someone_else".to_string(),
        })
        .await
        .expect("create namespace b");

    let table_a_id = create_table(&admin, &ns_a, &table_a, &domain_a, &user).await;
    let table_b_id =
        create_table(&admin, &ns_b, &table_b, &domain_b, "someone_else").await;

    let prefix_a = format!("/tmp/{table_a}/_vector_index/vec/-5/0");
    let prefix_b = format!("/tmp/{table_b}/_vector_index/vec/-5/0");
    let shard_a: i64 = pool
        .query(
            "insert into index_shard(kind, index_prefix) values ('vector', $1)
             returning shard_id",
            QueryType::RW,
            &[&prefix_a],
        )
        .await
        .expect("insert shard a")[0]
        .get(0);
    let shard_b: i64 = pool
        .query(
            "insert into index_shard(kind, index_prefix) values ('vector', $1)
             returning shard_id",
            QueryType::RW,
            &[&prefix_b],
        )
        .await
        .expect("insert shard b")[0]
        .get(0);
    pool.batch_execute(
        &format!(
            "insert into table_snapshot(table_id, snapshot_id, created_at)
             values ('{table_a_id}', 1, 1), ('{table_b_id}', 1, 2); \
             insert into snapshot_commit(
                 table_id, snapshot_id, partition_desc, version, commit_id
             ) values
                 ('{table_a_id}', 1, '-5', 1,
                  '00000000-0000-0000-0000-00000000000a'::uuid),
                 ('{table_b_id}', 1, '-5', 1,
                  '00000000-0000-0000-0000-00000000000b'::uuid); \
             insert into table_snapshot_tag(
                 table_id, tag, snapshot_id, created_at
             ) values
                 ('{table_a_id}', 'tag_a', 1, 1),
                 ('{table_b_id}', 'tag_b', 1, 2); \
             insert into index_commit(
                 shard_id, generation, version, header
             ) values
                 ({shard_a}, 1, 1, '\\x00'::bytea),
                 ({shard_b}, 1, 1, '\\x00'::bytea); \
             insert into pg.views(
                 view_id, view_namespace, view_schema, view_name,
                 definition, table_schema, domain, creator
             ) values
                 ('{ns_a}_view', '{ns_a}', 'public', 'v_a', 'select 1', '[]',
                  '{domain_a}', '{user}'),
                 ('{ns_b}_view', '{ns_b}', 'public', 'v_b', 'select 1', '[]',
                  '{domain_b}', 'someone_else'); \
             insert into pg.schemas(schema_namespace, schema_name)
             values ('{ns_a}', 'schema_a'), ('{ns_b}', 'schema_b');"
        ),
        QueryType::RW,
    )
    .await
    .expect("insert snapshot, index and pg rows");

    let mut connection = pool.get(QueryType::RW).await.expect("probe connection");
    let transaction = connection.transaction().await.expect("probe transaction");
    transaction
        .batch_execute(&format!("set local role {user}"))
        .await
        .expect("assume the probe role");

    let visible_snapshots: i64 = transaction
        .query_one(
            "select count(*) from table_snapshot where table_id = any($1)",
            &[&vec![table_a_id.clone(), table_b_id.clone()]],
        )
        .await
        .expect("read snapshots")
        .get(0);
    assert_eq!(visible_snapshots, 1, "only the probe's snapshot is visible");

    let visible_tags: i64 = transaction
        .query_one(
            "select count(*) from table_snapshot_tag where table_id = any($1)",
            &[&vec![table_a_id.clone(), table_b_id.clone()]],
        )
        .await
        .expect("read tags")
        .get(0);
    assert_eq!(visible_tags, 1, "only the probe's tag is visible");

    let visible_shards: i64 = transaction
        .query_one(
            "select count(*) from index_shard where index_prefix = any($1)",
            &[&vec![prefix_a.clone(), prefix_b.clone()]],
        )
        .await
        .expect("read index shards")
        .get(0);
    assert_eq!(visible_shards, 1, "only the probe's shard is visible");

    let visible_commits: i64 = transaction
        .query_one(
            "select count(*) from index_commit c
             join index_shard s using (shard_id)
             where s.index_prefix = any($1)",
            &[&vec![prefix_a.clone(), prefix_b.clone()]],
        )
        .await
        .expect("read index commits")
        .get(0);
    assert_eq!(visible_commits, 1, "only the probe's commit is visible");

    let visible_views: i64 = transaction
        .query_one(
            "select count(*) from pg.views where view_namespace = any($1)",
            &[&vec![ns_a.clone(), ns_b.clone()]],
        )
        .await
        .expect("read views")
        .get(0);
    assert_eq!(visible_views, 1, "only the probe's view is visible");

    let visible_schemas: i64 = transaction
        .query_one(
            "select count(*) from pg.schemas where schema_namespace = any($1)",
            &[&vec![ns_a.clone(), ns_b.clone()]],
        )
        .await
        .expect("read schemas")
        .get(0);
    assert_eq!(visible_schemas, 1, "only the probe's schema is visible");

    // The probe owns table_a, so it may write its snapshot row.
    transaction
        .execute(
            "insert into table_snapshot(table_id, snapshot_id, created_at)
             values ($1, 2, 3)",
            &[&table_a_id],
        )
        .await
        .expect("write the probe's own snapshot");

    // table_b belongs to another domain: the same write is refused.
    let error = transaction
        .execute(
            "insert into table_snapshot(table_id, snapshot_id, created_at)
             values ($1, 2, 3)",
            &[&table_b_id],
        )
        .await
        .expect_err("another domain's snapshot must be hidden");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected error: {error}"
    );
    let _ = transaction.rollback().await;

    admin
        .drop_table(&table_a, &ns_a)
        .await
        .expect("drop table a");
    admin
        .drop_table(&table_b, &ns_b)
        .await
        .expect("drop table b");
    pool.batch_execute(
        &format!(
            "delete from table_snapshot
             where table_id in ('{table_a_id}', '{table_b_id}'); \
             delete from snapshot_commit
             where table_id in ('{table_a_id}', '{table_b_id}'); \
             delete from table_snapshot_tag
             where table_id in ('{table_a_id}', '{table_b_id}'); \
             delete from index_commit
             where shard_id in ({shard_a}, {shard_b}); \
             delete from index_shard
             where shard_id in ({shard_a}, {shard_b}); \
             delete from namespace where namespace in ('{ns_a}', '{ns_b}'); \
             revoke all on table_snapshot, snapshot_commit, table_snapshot_tag,
                 index_shard, index_commit, index_lease, index_read_lease,
                 index_drop, pg.views, pg.schemas from {user}; \
             revoke usage on schema pg from {user}; \
             revoke {domain_a} from {user}; \
             revoke {user} from \"{owner}\"; \
             drop role {user}; \
             drop role {domain_a};"
        ),
        QueryType::RW,
    )
    .await
    .expect("clean up the RLS fixture");
}
