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
                 index_drop, discard_compressed_file_info, \
                 pg.views, pg.schemas to {user}; \
             grant usage, select on sequence \
                 index_shard_shard_id_seq, index_commit_commit_id_seq to {user}; \
             grant select on table_acl, namespace_acl, domain_admin to {user};"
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
             values ('{ns_a}', 'schema_a'), ('{ns_b}', 'schema_b'); \
             insert into table_acl(
                 table_id, grantee_domain, grantee_kind, grantee, privilege,
                 granted_by
             ) values
                 ('{table_a_id}', '{domain_a}', 'user', '{user}', 'ro', '{user}'),
                 ('{table_b_id}', '{domain_b}', 'user', '{user}', 'ro',
                  'someone_else'); \
             insert into namespace_acl(
                 namespace, grantee_domain, grantee_kind, grantee, privilege,
                 granted_by
             ) values
                 ('{ns_a}', '{domain_a}', 'user', '{user}', 'ro', '{user}'),
                 ('{ns_b}', '{domain_b}', 'user', '{user}', 'ro', 'someone_else'); \
             insert into domain_admin(domain, user_name)
             values ('{domain_a}', '{user}'), ('{domain_b}', 'someone_else'); \
             insert into discard_compressed_file_info(
                 file_path, table_path, partition_desc, timestamp, t_date
             ) values
                 ('file:///tmp/{table_a}/data.parquet',
                  'file:///tmp/{table_a}', '-5', 1, current_date),
                 ('file:///tmp/{table_b}/data.parquet',
                  'file:///tmp/{table_b}', '-5', 2, current_date);"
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

    let visible_discards: i64 = transaction
        .query_one(
            "select count(*) from discard_compressed_file_info
             where table_path = any($1)",
            &[&vec![
                format!("file:///tmp/{table_a}"),
                format!("file:///tmp/{table_b}"),
            ]],
        )
        .await
        .expect("read discard rows")
        .get(0);
    assert_eq!(visible_discards, 1, "only the probe's discard is visible");

    // The ACL directories are not a cross-domain directory either.
    let visible_table_grants: i64 = transaction
        .query_one(
            "select count(*) from table_acl where table_id = any($1)",
            &[&vec![table_a_id.clone(), table_b_id.clone()]],
        )
        .await
        .expect("read table ACLs")
        .get(0);
    assert_eq!(
        visible_table_grants, 1,
        "only the probe's table grant is visible"
    );

    let visible_namespace_grants: i64 = transaction
        .query_one(
            "select count(*) from namespace_acl where namespace = any($1)",
            &[&vec![ns_a.clone(), ns_b.clone()]],
        )
        .await
        .expect("read namespace ACLs")
        .get(0);
    assert_eq!(
        visible_namespace_grants, 1,
        "only the probe's namespace grant is visible"
    );

    let visible_admins: i64 = transaction
        .query_one(
            "select count(*) from domain_admin where domain = any($1)",
            &[&vec![domain_a.clone(), domain_b.clone()]],
        )
        .await
        .expect("read domain admins")
        .get(0);
    assert_eq!(
        visible_admins, 1,
        "only the probe's domain admin is visible"
    );

    // The probe owns table_a, so it may write its snapshot row.
    transaction
        .execute(
            "insert into table_snapshot(table_id, snapshot_id, created_at)
             values ($1, 2, 3)",
            &[&table_a_id],
        )
        .await
        .expect("write the probe's own snapshot");

    // The probe may enqueue a file under its own table, but not a file under
    // another table even when the row's table_path is its own.
    transaction
        .execute(
            "insert into discard_compressed_file_info(
                 file_path, table_path, partition_desc, timestamp, t_date
             ) values ('file:///tmp/' || $1 || '/own.parquet', $2, '-5', 3,
                       current_date)",
            &[&table_a, &format!("file:///tmp/{table_a}")],
        )
        .await
        .expect("write the probe's own discard row");
    transaction
        .batch_execute("savepoint discard_containment")
        .await
        .expect("discard containment savepoint");
    let error = transaction
        .execute(
            "insert into discard_compressed_file_info(
                 file_path, table_path, partition_desc, timestamp, t_date
             ) values ('file:///tmp/' || $1 || '/data.parquet', $2, '-5', 4,
                       current_date)",
            &[&table_b, &format!("file:///tmp/{table_a}")],
        )
        .await
        .expect_err("a file outside the row's table path must be refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected discard containment error: {error}"
    );
    transaction
        .batch_execute("rollback to savepoint discard_containment")
        .await
        .expect("discard containment rollback");
    transaction
        .batch_execute("savepoint discard_cross_domain")
        .await
        .expect("discard cross-domain savepoint");
    let error = transaction
        .execute(
            "insert into discard_compressed_file_info(
                 file_path, table_path, partition_desc, timestamp, t_date
             ) values ('file:///tmp/' || $1 || '/data.parquet', $2, '-5', 5,
                       current_date)",
            &[&table_b, &format!("file:///tmp/{table_b}")],
        )
        .await
        .expect_err("another domain's discard row must be refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected cross-domain discard error: {error}"
    );
    transaction
        .batch_execute("rollback to savepoint discard_cross_domain")
        .await
        .expect("discard cross-domain rollback");

    // Text and vector indexes share the index_shard/index_commit ledger.  The
    // tenant may write the text rows of its own table, because text-index
    // maintenance runs under the tenant role, while the restrictive vector
    // ledger policies keep vector rows service-owned so the verified
    // source-proof guard can trust them.
    let text_prefix = format!("/tmp/{table_a}/_text_index/body/-5/0");
    let text_shard: i64 = transaction
        .query_one(
            "insert into index_shard(kind, index_prefix) values ('text', $1)
             returning shard_id",
            &[&text_prefix],
        )
        .await
        .expect("tenant text index shard")
        .get(0);
    transaction
        .execute(
            "insert into index_commit(shard_id, generation, version, header)
             values ($1, 1, 1, '\\x00'::bytea)",
            &[&text_shard],
        )
        .await
        .expect("tenant text index commit");
    transaction
        .execute(
            "update index_commit set generation = generation where shard_id = $1",
            &[&text_shard],
        )
        .await
        .expect("tenant text index commit update");
    transaction
        .execute(
            "delete from index_commit where shard_id = $1",
            &[&text_shard],
        )
        .await
        .expect("tenant text index commit delete");
    transaction
        .execute(
            "delete from index_shard where shard_id = $1",
            &[&text_shard],
        )
        .await
        .expect("tenant text index shard delete");

    transaction
        .batch_execute("savepoint tenant_vector_shard_insert")
        .await
        .expect("vector shard savepoint");
    let error = transaction
        .execute(
            "insert into index_shard(kind, index_prefix) values ('vector', $1)",
            &[&prefix_a],
        )
        .await
        .expect_err("tenant vector shard insert must be refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected vector shard insert error: {error}"
    );
    transaction
        .batch_execute("rollback to savepoint tenant_vector_shard_insert")
        .await
        .expect("vector shard rollback");

    transaction
        .batch_execute("savepoint tenant_vector_commit_insert")
        .await
        .expect("vector commit savepoint");
    let error = transaction
        .execute(
            "insert into index_commit(shard_id, generation, version, header)
             values ($1, 9, 1, '\\x00'::bytea)",
            &[&shard_a],
        )
        .await
        .expect_err("tenant vector commit insert must be refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected vector commit insert error: {error}"
    );
    transaction
        .batch_execute("rollback to savepoint tenant_vector_commit_insert")
        .await
        .expect("vector commit rollback");

    transaction
        .batch_execute("savepoint tenant_vector_tamper")
        .await
        .expect("vector tamper savepoint");
    assert_eq!(
        transaction
            .execute(
                "update index_commit set generation = generation + 1
                 where shard_id = $1",
                &[&shard_a],
            )
            .await
            .expect("vector commit update is filtered"),
        0,
        "vector commit update must be filtered by the restrictive policy"
    );
    // Deleting a table or index removes its ledger rows in the caller's
    // tenant session.  Deletion cannot forge a proof-covered commit, so it
    // stays allowed; only INSERT and UPDATE are service-owned.
    assert_eq!(
        transaction
            .execute("delete from index_commit where shard_id = $1", &[&shard_a])
            .await
            .expect("vector commit delete follows the drop-table path"),
        1,
        "drop-table cleanup must be able to remove vector commits"
    );
    assert_eq!(
        transaction
            .execute("delete from index_shard where shard_id = $1", &[&shard_a])
            .await
            .expect("vector shard delete follows the drop-table path"),
        1,
        "drop-table cleanup must be able to remove vector shards"
    );
    transaction
        .batch_execute("rollback to savepoint tenant_vector_tamper")
        .await
        .expect("vector tamper rollback");

    // A text shard cannot be promoted to a vector shard.
    transaction
        .batch_execute("savepoint tenant_text_to_vector")
        .await
        .expect("text-to-vector savepoint");
    let text_shard: i64 = transaction
        .query_one(
            "insert into index_shard(kind, index_prefix) values ('text', $1)
             returning shard_id",
            &[&text_prefix],
        )
        .await
        .expect("re-create text shard")
        .get(0);
    let error = transaction
        .execute(
            "update index_shard set kind = 'vector' where shard_id = $1",
            &[&text_shard],
        )
        .await
        .expect_err("promoting a text shard to vector must be refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "unexpected text-to-vector promotion error: {error}"
    );
    transaction
        .batch_execute("rollback to savepoint tenant_text_to_vector")
        .await
        .expect("text-to-vector rollback");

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
             delete from discard_compressed_file_info
             where table_path in ('file:///tmp/{table_a}', 'file:///tmp/{table_b}'); \
             delete from table_acl
             where table_id in ('{table_a_id}', '{table_b_id}'); \
             delete from namespace_acl
             where namespace in ('{ns_a}', '{ns_b}'); \
             delete from domain_admin
             where domain in ('{domain_a}', '{domain_b}'); \
             delete from namespace where namespace in ('{ns_a}', '{ns_b}'); \
             revoke all on table_snapshot, snapshot_commit, table_snapshot_tag,
                 index_shard, index_commit, index_lease, index_read_lease,
                 index_drop, discard_compressed_file_info, pg.views, pg.schemas
                 from {user}; \
             revoke all on sequence
                 index_shard_shard_id_seq, index_commit_commit_id_seq
                 from {user}; \
             revoke all on table_acl, namespace_acl, domain_admin from {user}; \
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

#[tokio::test]
async fn service_schema_rls_follows_domain_and_target() {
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
                     where oid = 'federation.servers'::regclass)
                    and (select relrowsecurity from pg_class
                         where oid = 'job.queries'::regclass)
                    and (select relrowsecurity from pg_class
                         where oid = 'ivm.views'::regclass)
                    and (select relrowsecurity from pg_class
                         where oid = 'subscription.subscriptions'::regclass)",
            QueryType::RW,
            &[],
        )
        .await
        .expect("read service-schema RLS state")[0]
        .get(0);
    if !installed {
        eprintln!("skipping service-schema RLS test: RLS is not installed");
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
        eprintln!("skipping service-schema RLS test: current role cannot create roles");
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
    let table_a_id = format!("table_{}", uuid::Uuid::new_v4().simple());
    let table_b_id = format!("table_{}", uuid::Uuid::new_v4().simple());
    let server_a = unique("srv_a");
    let server_b = unique("srv_b");
    let job_a = uuid::Uuid::new_v4();
    let job_b = uuid::Uuid::new_v4();
    let view_a = unique("view_a");
    let view_b = unique("view_b");
    let sub_a = unique("sub_a");
    let sub_b = unique("sub_b");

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
    .expect("create service-schema probe roles");
    pool.batch_execute(
        &format!(
            "grant usage on schema federation, job, ivm, subscription to {user}; \
             grant select, insert, update, delete on \
                 federation.servers, federation.foreign_tables, \
                 federation.user_mappings, job.queries, \
                 ivm.views, ivm.cursors, ivm.epochs, ivm.states, \
                 ivm.consumers, ivm.view_commits, ivm.view_locks, \
                 ivm.view_partitions, subscription.subscriptions, \
                 subscription.tables, subscription.progress, \
                 subscription.mysql_state to {user};"
        ),
        QueryType::RW,
    )
    .await
    .expect("grant service-schema table privileges");

    pool.batch_execute(
        &format!(
            "insert into namespace(namespace, properties, comment, domain, creator)
             values ('{ns_a}', '{{}}', '', '{domain_a}', '{user}'),
                    ('{ns_b}', '{{}}', '', '{domain_b}', 'someone_else'); \
             insert into table_info(
                 table_id, table_namespace, table_name, table_path,
                 table_schema, properties, partitions, domain, creator
             ) values
                 ('{table_a_id}', '{ns_a}', '{table_a}',
                  'file:///tmp/{table_a}', '[]', '{{}}', ';',
                  '{domain_a}', '{user}'),
                 ('{table_b_id}', '{ns_b}', '{table_b}',
                  'file:///tmp/{table_b}', '[]', '{{}}', ';',
                  '{domain_b}', 'someone_else'); \
             insert into federation.servers(
                 server_name, domain, creator, created_at, updated_at
             ) values
                 ('{server_a}', '{domain_a}', '{user}', 1, 1),
                 ('{server_b}', '{domain_b}', 'someone_else', 1, 1); \
             insert into federation.foreign_tables(
                 database, local_schema, local_name, server_name,
                 remote_schema, remote_table, schema_json, domain, creator,
                 created_at, updated_at
             ) values
                 ('{ns_a}', 'public', 'ft_a', '{server_a}', 'public', 'ra',
                  '[]', '{domain_a}', '{user}', 1, 1),
                 ('{ns_b}', 'public', 'ft_b', '{server_b}', 'public', 'rb',
                  '[]', '{domain_b}', 'someone_else', 1, 1); \
             insert into federation.user_mappings(
                 server_name, pg_user, options, updated_at
             ) values
                 ('{server_a}', '{user}', '{{}}', 1),
                 ('{server_a}', 'other_user', '{{}}', 1),
                 ('{server_b}', '{user}', '{{}}', 1); \
             insert into job.queries(
                 query_id, user_name, database_name, domain, sql_text,
                 settings, created_at
             ) values
                 ('{job_a}', '{user}', '{ns_a}', '{domain_a}',
                  'select 1', '{{}}', 1),
                 ('{job_b}', 'other_user', '{ns_b}', '{domain_b}',
                  'select 1', '{{}}', 1); \
             insert into ivm.views(view_id, spec, created_at)
             values ('{view_a}', '{{}}', 1), ('{view_b}', '{{}}', 1); \
             insert into ivm.states(
                 view_id, role, table_id, table_name, namespace, table_path,
                 created_at
             ) values
                 ('{view_a}', 'mv', '{table_a_id}', '{table_a}', '{ns_a}',
                  'file:///tmp/{table_a}', 1),
                 ('{view_b}', 'mv', '{table_b_id}', '{table_b}', '{ns_b}',
                  'file:///tmp/{table_b}', 1); \
             insert into ivm.cursors(
                 view_id, source_table_id, partition_desc, last_version,
                 last_timestamp
             ) values
                 ('{view_a}', '{table_a_id}', '-5', 1, 1),
                 ('{view_b}', '{table_b_id}', '-5', 1, 1); \
             insert into ivm.epochs(
                 view_id, generation, epoch, window_key, status,
                 to_versions, created_at
             ) values
                 ('{view_a}', 1, 1, 'w', 'committed', '[]', 1),
                 ('{view_b}', 1, 1, 'w', 'committed', '[]', 1); \
             insert into subscription.subscriptions(
                 subscription_id, slot_name, publication, source_url,
                 created_at, updated_at
             ) values
                 ('{sub_a}', '{sub_a}_slot', '{sub_a}_pub',
                  'postgresql://source/a', 1, 1),
                 ('{sub_b}', '{sub_b}_slot', '{sub_b}_pub',
                  'postgresql://source/b', 1, 1); \
             insert into subscription.tables(
                 subscription_id, source_schema, source_table,
                 source_relation_oid, target_namespace, target_table,
                 target_table_id, primary_key, created_at, updated_at
             ) values
                 ('{sub_a}', 'public', 'ra', 1, '{ns_a}', '{table_a}',
                  '{table_a_id}', 'id', 1, 1),
                 ('{sub_b}', 'public', 'rb', 2, '{ns_b}', '{table_b}',
                  '{table_b_id}', 'id', 1, 1); \
             insert into subscription.progress(
                 subscription_id, processed_lsn, updated_at
             ) values ('{sub_a}', 1, 1), ('{sub_b}', 1, 1);"
        ),
        QueryType::RW,
    )
    .await
    .expect("seed service-schema rows");

    let mut connection = pool.get(QueryType::RW).await.expect("probe connection");
    let transaction = connection.transaction().await.expect("probe transaction");
    transaction
        .batch_execute(&format!("set local role {user}"))
        .await
        .expect("assume the service-schema probe role");

    let visible_servers: i64 = transaction
        .query_one(
            "select count(*) from federation.servers where server_name = any($1)",
            &[&vec![server_a.clone(), server_b.clone()]],
        )
        .await
        .expect("read federation servers")
        .get(0);
    assert_eq!(visible_servers, 1);

    let visible_mappings: i64 = transaction
        .query_one(
            "select count(*) from federation.user_mappings
             where server_name = any($1)",
            &[&vec![server_a.clone(), server_b.clone()]],
        )
        .await
        .expect("read user mappings")
        .get(0);
    assert_eq!(visible_mappings, 1);

    let visible_jobs: i64 = transaction
        .query_one(
            "select count(*) from job.queries where query_id = any($1)",
            &[&vec![job_a, job_b]],
        )
        .await
        .expect("read jobs")
        .get(0);
    assert_eq!(visible_jobs, 1);

    let visible_ivm_views: i64 = transaction
        .query_one(
            "select count(*) from ivm.views where view_id = any($1)",
            &[&vec![view_a.clone(), view_b.clone()]],
        )
        .await
        .expect("read ivm views")
        .get(0);
    assert_eq!(visible_ivm_views, 1);

    let visible_ivm_states: i64 = transaction
        .query_one(
            "select count(*) from ivm.states where view_id = any($1)",
            &[&vec![view_a.clone(), view_b.clone()]],
        )
        .await
        .expect("read ivm states")
        .get(0);
    assert_eq!(visible_ivm_states, 1);

    let visible_subscriptions: i64 = transaction
        .query_one(
            "select count(*) from subscription.subscriptions
             where subscription_id = any($1)",
            &[&vec![sub_a.clone(), sub_b.clone()]],
        )
        .await
        .expect("read subscriptions")
        .get(0);
    assert_eq!(visible_subscriptions, 1);

    let visible_targets: i64 = transaction
        .query_one(
            "select count(*) from subscription.tables
             where subscription_id = any($1)",
            &[&vec![sub_a.clone(), sub_b.clone()]],
        )
        .await
        .expect("read subscription targets")
        .get(0);
    assert_eq!(visible_targets, 1);

    let visible_progress: i64 = transaction
        .query_one(
            "select count(*) from subscription.progress
             where subscription_id = any($1)",
            &[&vec![sub_a.clone(), sub_b.clone()]],
        )
        .await
        .expect("read subscription progress")
        .get(0);
    assert_eq!(visible_progress, 1);

    // Every service schema refuses a row that belongs to another domain or
    // target table.
    for (label, sql) in [
        (
            "federation server",
            format!(
                "insert into federation.servers(
                     server_name, domain, creator, created_at, updated_at
                 ) values ('{server_b}_new', '{domain_b}', '{user}', 1, 1)"
            ),
        ),
        (
            "job query",
            format!(
                "insert into job.queries(
                     query_id, user_name, database_name, domain, sql_text,
                     settings, created_at
                 ) values (
                     '{}', 'other_user', '{ns_b}', '{domain_b}',
                     'select 1', '{{}}', 1
                 )",
                uuid::Uuid::new_v4()
            ),
        ),
        (
            "ivm state",
            format!(
                "insert into ivm.states(
                     view_id, role, table_id, table_name, namespace,
                     table_path, created_at
                 ) values (
                     '{view_b}', 'state', '{table_b_id}', '{table_b}',
                     '{ns_b}', 'file:///tmp/{table_b}', 1
                 )"
            ),
        ),
        (
            "subscription target",
            format!(
                "insert into subscription.tables(
                     subscription_id, source_schema, source_table,
                     source_relation_oid, target_namespace, target_table,
                     target_table_id, primary_key, created_at, updated_at
                 ) values (
                     '{sub_b}', 'public', 'rb', 2, '{ns_b}', '{table_b}',
                     '{table_b_id}', 'id', 1, 1
                 )"
            ),
        ),
    ] {
        transaction
            .batch_execute("savepoint service_schema_probe")
            .await
            .expect("create probe savepoint");
        let error = transaction
            .execute(&sql, &[])
            .await
            .expect_err(&format!("{label} must be refused"));
        assert_eq!(
            error.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "{label}: {error}"
        );
        transaction
            .batch_execute("rollback to savepoint service_schema_probe")
            .await
            .expect("roll back the refused insert");
    }
    let _ = transaction.rollback().await;

    pool.batch_execute(
        &format!(
            "delete from subscription.progress
             where subscription_id in ('{sub_a}', '{sub_b}'); \
             delete from subscription.tables
             where subscription_id in ('{sub_a}', '{sub_b}'); \
             delete from subscription.subscriptions
             where subscription_id in ('{sub_a}', '{sub_b}'); \
             delete from ivm.cursors
             where view_id in ('{view_a}', '{view_b}'); \
             delete from ivm.epochs
             where view_id in ('{view_a}', '{view_b}'); \
             delete from ivm.states
             where view_id in ('{view_a}', '{view_b}'); \
             delete from ivm.views
             where view_id in ('{view_a}', '{view_b}'); \
             delete from job.queries
             where query_id in ('{job_a}', '{job_b}'); \
             delete from federation.user_mappings
             where server_name in ('{server_a}', '{server_b}'); \
             delete from federation.foreign_tables
             where local_name in ('ft_a', 'ft_b'); \
             delete from federation.servers
             where server_name in ('{server_a}', '{server_b}'); \
             delete from table_info
             where table_id in ('{table_a_id}', '{table_b_id}'); \
             delete from namespace where namespace in ('{ns_a}', '{ns_b}'); \
             revoke all on federation.servers, federation.foreign_tables,
                 federation.user_mappings, job.queries, ivm.views,
                 ivm.cursors, ivm.epochs, ivm.states, ivm.consumers,
                 ivm.view_commits, ivm.view_locks, ivm.view_partitions,
                 subscription.subscriptions, subscription.tables,
                 subscription.progress, subscription.mysql_state
                 from {user}; \
             revoke usage on schema federation, job, ivm, subscription
                 from {user}; \
             revoke {domain_a} from {user}; \
             revoke {user} from \"{owner}\"; \
             drop role {user}; \
             drop role {domain_a};"
        ),
        QueryType::RW,
    )
    .await
    .expect("clean up the service-schema RLS fixture");
}
