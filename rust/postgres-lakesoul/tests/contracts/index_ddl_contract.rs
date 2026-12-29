// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL-side vector/text index DDL against the real server.

use crate::support;

use anyhow::{Context, Result, ensure};
use lakesoul_common::IndexKind;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_ddl_creates_and_rebuilds() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE index_ddl_docs (\
                       id BIGINT NOT NULL PRIMARY KEY,\
                       body TEXT,\
                       embedding vector(4))\
                     WITH (vector_index_columns = '[{\"column\":\"embedding\",\"dim\":4}]',\
                           text_index_columns = '[{\"column\":\"body\"}]')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO index_ddl_docs VALUES \
                       (1, 'apple apple banana', '[1,0,0,0]'),\
                       (2, 'banana cherry', '[0,1,0,0]'::vector(4)),\
                       (3, 'cherry apple', CAST(ARRAY[0,0,1,0] AS FLOAT[]))",
                )
                .await?;

            let vector = h
                .lake
                .query(
                    "SELECT id FROM index_ddl_docs \
                     ORDER BY embedding <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(
                vector.iter().map(|row| row.get::<_, i64>(0)).collect::<Vec<_>>()
                    == vec![1],
                "unexpected vector order"
            );
            let text = h
                .lake
                .query(
                    "SELECT id, text_score(body, 'apple') AS score \
                     FROM index_ddl_docs WHERE text_match(body, 'apple') \
                     ORDER BY score DESC LIMIT 2",
                    &[],
                )
                .await?;
            ensure!(
                text.iter().map(|row| row.get::<_, i64>(0)).collect::<Vec<_>>()
                    == vec![1, 3],
                "unexpected text order"
            );

            // The access method and its tuning knobs are accepted; LakeSoul
            // builds the same IVF index either way.
            h.lake
                .batch_execute(
                    "CREATE TABLE index_ddl_late (\
                       id BIGINT NOT NULL PRIMARY KEY,\
                       body TEXT,\
                       embedding vector(4))",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO index_ddl_late VALUES \
                       (1, 'kiwi', CAST(ARRAY[1,0,0,0] AS FLOAT[])),\
                       (2, 'pear', CAST(ARRAY[0,1,0,0] AS FLOAT[]))",
                )
                .await?;
            h.lake
                .batch_execute(
                    "CREATE INDEX index_ddl_late_vec ON index_ddl_late \
                     USING hnsw (embedding) \
                     WITH (m = 16, ef_construction = 64)",
                )
                .await?;
            h.lake
                .execute(
                    "CREATE INDEX index_ddl_late_text ON index_ddl_late \
                     USING gin (body) WITH (fastupdate = on)",
                    &[],
                )
                .await?;
            let late = h
                .lake
                .query(
                    "SELECT id FROM index_ddl_late \
                     ORDER BY embedding <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(late[0].get::<_, i64>(0) == 1, "late vector index");

            // A deferred declaration starts without an index.  The planner
            // must keep the exact distance sort until the runner builds it.
            h.lake
                .batch_execute(
                    "CREATE TABLE index_ddl_deferred (\
                       id BIGINT NOT NULL PRIMARY KEY,\
                       v vector(4))\
                     WITH (vector_index_columns = '[{\"column\":\"v\",\"dim\":4}]',\
                           index_maintenance = 'deferred')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO index_ddl_deferred VALUES \
                       (1, '[1,0,0,0]'), (2, '[0,1,0,0]')",
                )
                .await?;
            let early = h
                .lake
                .query(
                    "SELECT id FROM index_ddl_deferred \
                     ORDER BY v <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(
                early[0].get::<_, i64>(0) == 1,
                "deferred table must fall back to the exact ordered scan"
            );

            h.lake
                .batch_execute(
                    "ALTER TABLE index_ddl_late SET (index_maintenance = 'deferred')",
                )
                .await?;
            h.lake.batch_execute("REINDEX TABLE index_ddl_late").await?;
            // The extended protocol takes the same rewrite path.
            h.lake
                .execute("REINDEX TABLE index_ddl_late", &[])
                .await?;
            let report = h
                .lake
                .query(
                    "SELECT lakesoul_rebuild_index('index_ddl_late', 'all')",
                    &[],
                )
                .await?;
            ensure!(
                report[0].get::<_, String>(0).contains("\"vector_shards\""),
                "rebuild report"
            );

            // `ALTER TABLE SET` only declares the index; the exact ordered
            // scan answers until REINDEX builds it.
            h.lake
                .batch_execute(
                    "CREATE TABLE index_ddl_alter (\
                       id BIGINT NOT NULL PRIMARY KEY, v vector(4))",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO index_ddl_alter VALUES \
                       (1, '[1,0,0,0]'), (2, '[0,1,0,0]')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "ALTER TABLE index_ddl_alter SET \
                     (vector_index_columns = '[{\"column\":\"v\",\"dim\":4}]')",
                )
                .await?;
            let declared = h
                .lake
                .query(
                    "SELECT id FROM index_ddl_alter \
                     ORDER BY v <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(
                declared[0].get::<_, i64>(0) == 1,
                "ALTER declaration must use the exact ordered scan"
            );
            h.lake
                .batch_execute("REINDEX TABLE index_ddl_alter")
                .await?;

            // Enable the vector worker for the existing declaration through
            // the PostgreSQL endpoint. Verify metadata and query fallback.
            let identity = h.table_identity("index_ddl_alter").await?;
            let properties = || async {
                let row = h
                    .reference
                    .query_one(
                        "SELECT properties FROM public.table_info WHERE table_id = $1",
                        &[&identity.table_id],
                    )
                    .await?;
                Ok::<serde_json::Value, anyhow::Error>(row.try_get(0)?)
            };
            let before = properties().await?;
            for removed in [
                "vector_index_maintenance",
                "vector_maintenance_mode",
                "vector_maintenance",
            ] {
                ensure!(
                    before.get(removed).is_none(),
                    "legacy vector maintenance property {removed} must not be persisted"
                );
            }
            // The old opt-in option is gone; background maintenance is the
            // default for a declared vector index.
            let error = h
                .lake
                .execute(
                    "ALTER TABLE index_ddl_alter SET \
                     (vector_index_maintenance = 'deferred')",
                    &[],
                )
                .await
                .expect_err("legacy vector_index_maintenance must be refused");
            ensure!(
                format!("{error:?}").contains("0A000"),
                "unexpected legacy option error: {error:?}"
            );
            // `index_maintenance=off` is the only table-level opt-out and does
            // not disturb the declared index or its epoch.
            let off_sql = "ALTER TABLE index_ddl_alter SET (index_maintenance = 'off')";
            h.lake.execute(off_sql, &[]).await?;
            let off = properties().await?;
            ensure!(off["index_maintenance"] == "off");
            ensure!(off["vector_index_columns"] == before["vector_index_columns"]);
            ensure!(off["vector_index_available"] == before["vector_index_available"]);
            ensure!(off["vector_index_epoch"] == before["vector_index_epoch"]);
            h.lake.execute(off_sql, &[]).await?;
            ensure!(properties().await? == off, "setting the same mode is idempotent");
            let exact = h
                .lake
                .query_one(
                    "SELECT id FROM index_ddl_alter \
                     ORDER BY v <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(exact.get::<_, i64>(0) == 1, "query before the worker publishes a proof");
            h.lake
                .batch_execute("ALTER TABLE index_ddl_alter RESET (index_maintenance)")
                .await?;

            h.lake
                .batch_execute(
                    "CREATE TABLE index_ddl_deferred_index (\
                       id BIGINT NOT NULL PRIMARY KEY, v vector(4))",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO index_ddl_deferred_index VALUES \
                       (1, '[1,0,0,0]'), (2, '[0,1,0,0]')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "ALTER TABLE index_ddl_deferred_index \
                     SET (index_maintenance = 'deferred')",
                )
                .await?;
            h.lake
                .execute(
                    "CREATE INDEX index_ddl_deferred_index_v \
                     ON index_ddl_deferred_index USING hnsw (v)",
                    &[],
                )
                .await?;
            let deferred_index = h
                .lake
                .query(
                    "SELECT id FROM index_ddl_deferred_index \
                     ORDER BY v <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(
                deferred_index[0].get::<_, i64>(0) == 1,
                "deferred CREATE INDEX must use the exact ordered scan"
            );

            // Refusals keep their PostgreSQL SQLSTATEs.
            let error = h
                .lake
                .execute("CREATE INDEX i ON index_ddl_late USING btree (id)", &[])
                .await
                .expect_err("btree must be refused");
            ensure!(
                format!("{error:?}").contains("0A000"),
                "unexpected btree error: {error:?}"
            );
            // Named REINDEX rebuilds just that index.
            h.lake
                .execute("REINDEX INDEX index_ddl_late_vec", &[])
                .await?;
            let error = h
                .lake
                .execute(
                    "ALTER TABLE index_ddl_late RESET (vector_index_columns)",
                    &[],
                )
                .await
                .expect_err("removing a vector declaration must be refused");
            ensure!(
                format!("{error:?}").contains("0A000"),
                "unexpected RESET error: {error:?}"
            );
            Ok(())
        })
    })
    .await
}

/// `index_maintenance` is deferred-only: absent (default), `deferred`, and
/// `off` are the accepted values, anything else is rejected as an invalid
/// option value. `off` disables automatic maintenance only; an explicit
/// `CREATE INDEX` still builds synchronously.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_maintenance_modes_and_off_explicit_build() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            for (table, mode) in [
                ("im_default", None),
                ("im_deferred", Some("deferred")),
                ("im_off", Some("off")),
            ] {
                let maintenance = mode
                    .map(|mode| format!(", index_maintenance = '{mode}'"))
                    .unwrap_or_default();
                h.lake
                    .batch_execute(&format!(
                        "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
                         WITH (text_index_columns = '[{{\"column\":\"body\"}}]'{maintenance})"
                    ))
                    .await
                    .with_context(|| format!("create {table}"))?;
            }
            let properties = |table: &'static str| async move {
                let row = h
                    .reference
                    .query_one(
                        "SELECT properties FROM public.table_info \
                         WHERE table_namespace = $1 AND table_name = $2",
                        &[&h.lake_namespace, &table],
                    )
                    .await?;
                Ok::<serde_json::Value, anyhow::Error>(row.try_get(0)?)
            };
            ensure!(
                properties("im_default").await?.get("index_maintenance").is_none(),
                "the default table must not store an index_maintenance property"
            );
            ensure!(
                properties("im_deferred").await?["index_maintenance"] == "deferred",
                "deferred must be stored verbatim"
            );
            ensure!(
                properties("im_off").await?["index_maintenance"] == "off",
                "off must be stored verbatim"
            );

            h.lake
                .batch_execute("ALTER TABLE im_default SET (index_maintenance = 'deferred')")
                .await?;
            ensure!(
                properties("im_default").await?["index_maintenance"] == "deferred",
                "ALTER SET deferred must store the mode"
            );
            h.lake
                .batch_execute("ALTER TABLE im_default SET (index_maintenance = 'off')")
                .await?;
            ensure!(
                properties("im_default").await?["index_maintenance"] == "off",
                "ALTER SET off must store the mode"
            );
            h.lake
                .batch_execute("ALTER TABLE im_default RESET (index_maintenance)")
                .await?;
            ensure!(
                properties("im_default").await?.get("index_maintenance").is_none(),
                "ALTER RESET must restore the default"
            );

            for sql in [
                "CREATE TABLE im_bad (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
                 WITH (text_index_columns = '[{\"column\":\"body\"}]', \
                       index_maintenance = 'invalid')",
                "ALTER TABLE im_default SET (index_maintenance = 'invalid')",
            ] {
                let error = h
                    .lake
                    .batch_execute(sql)
                    .await
                    .expect_err("invalid index_maintenance must be refused");
                ensure!(
                    error
                        .as_db_error()
                        .is_some_and(|db| db.code().code() == "22023"
                            && db.message().contains("expects deferred or off")),
                    "unexpected invalid index_maintenance error for `{sql}`: {error:?}"
                );
            }

            // `off` opts out of automatic maintenance, not out of an explicit
            // CREATE INDEX build.
            h.lake
                .batch_execute(
                    "CREATE TABLE im_off_explicit (\
                       id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
                     WITH (index_maintenance = 'off')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO im_off_explicit VALUES \
                     (1, 'apple pie'), (2, 'banana bread'), (3, 'apple juice')",
                )
                .await?;
            h.lake
                .execute(
                    "CREATE INDEX im_off_explicit_text ON im_off_explicit \
                     USING gin (body)",
                    &[],
                )
                .await
                .context("explicit CREATE INDEX on an off table")?;
            let artifacts = h
                .table_file_bytes("im_off_explicit")
                .await?
                .into_keys()
                .filter(|path| path.contains(IndexKind::Text.directory()))
                .collect::<Vec<_>>();
            ensure!(
                !artifacts.is_empty(),
                "explicit CREATE INDEX must build text artifacts even when off"
            );
            let rows = h
                .lake
                .query(
                    "SELECT id FROM im_off_explicit WHERE text_match(body, 'apple') \
                     ORDER BY text_score(body, 'apple') DESC LIMIT 10",
                    &[],
                )
                .await?;
            let mut ids = rows
                .iter()
                .map(|row| row.get::<_, i64>(0))
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ensure!(
                ids == vec![1, 3],
                "explicitly built text index must serve the relevance route, got {ids:?}"
            );
            ensure!(
                properties("im_off_explicit").await?["index_maintenance"] == "off",
                "explicit CREATE INDEX must not change the opt-out"
            );

            for table in ["im_default", "im_deferred", "im_off", "im_off_explicit"] {
                h.lake
                    .batch_execute(&format!("DROP TABLE {table}"))
                    .await?;
            }
            eprintln!(
                "PASS case=index-maintenance-modes default=absent deferred=stored \
                 off=stored invalid=22023 explicit-create=built"
            );
            Ok(())
        })
    })
    .await
}

/// `lakesoul_rebuild_index` and `lakesoul_drop_vector_index` are SELECT-shaped
/// but mutate table metadata/files. A same-domain read-only user must not be
/// able to invoke them on another user's table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_udfs_require_table_ownership() -> Result<()> {
    use crate::support::RBAC_TEAM_A;

    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let table = format!("index_acl_{}", uuid::Uuid::new_v4().simple());

            let alice = h
                .connect_attempt(&h.lake_config_as(
                    &namespace,
                    "alice",
                    Some(&alice_token),
                ))
                .await??;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, \
                     embedding vector(4))"
                ))
                .await?;
            let bob = h
                .connect_attempt(&h.lake_config_as(&namespace, "bob", Some(&bob_token)))
                .await??;

            let error = bob
                .query_one(
                    &format!("SELECT lakesoul_rebuild_index('{table}', 'all')"),
                    &[],
                )
                .await
                .expect_err("a read-only user must not rebuild another table's indexes");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.message().contains("permission denied")),
                "unexpected rebuild error: {error}"
            );

            let error = bob
                .query_one(
                    &format!(
                        "SELECT lakesoul_drop_vector_index(\
                           '{table}', '{namespace}', 'embedding', false, true, \
                           0.0, true, true)"
                    ),
                    &[],
                )
                .await
                .expect_err("a read-only user must not drop another table's index");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.message().contains("permission denied")),
                "unexpected drop-index error: {error}"
            );

            // DROP INDEX / REINDEX INDEX use the same table DDL privilege.
            alice
                .batch_execute(&format!(
                    "CREATE INDEX {table}_vec ON {table} USING hnsw (embedding)"
                ))
                .await?;
            for sql in [
                format!("DROP INDEX {table}_vec"),
                format!("REINDEX INDEX {table}_vec"),
            ] {
                let error = bob
                    .execute(&sql, &[])
                    .await
                    .expect_err("a read-only user must not change another table's index");
                ensure!(
                    error
                        .as_db_error()
                        .is_some_and(|db| db.message().contains("permission denied")),
                    "unexpected index DDL error for {sql}: {error}"
                );
            }
            alice
                .batch_execute(&format!("REINDEX INDEX {table}_vec"))
                .await?;
            alice
                .batch_execute(&format!("DROP INDEX {table}_vec"))
                .await?;

            alice.batch_execute(&format!("DROP TABLE {table}")).await?;
            Ok(())
        })
    })
    .await
}

/// The index UDF authorization must resolve `schema.table`, not strip the
/// schema and look for a public table. A read-only user targeting a
/// custom-schema table must get `permission denied`, not `not found`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_index_udf_authorization() -> Result<()> {
    use crate::support::RBAC_TEAM_A;

    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.lake_namespace.clone();
            let schema = format!("idx_marts_{}", uuid::Uuid::new_v4().simple());
            let table = format!("idx_same_{}", uuid::Uuid::new_v4().simple());
            let custom = format!("{schema}.{table}");

            let alice = h
                .connect_attempt(&h.lake_config_as(
                    &namespace,
                    "alice",
                    Some(&alice_token),
                ))
                .await??;
            alice
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            alice
                .batch_execute(&format!(
                    "CREATE TABLE {custom} (\
                       id BIGINT NOT NULL PRIMARY KEY,\
                       embedding vector(4))"
                ))
                .await?;

            let bob = h
                .connect_attempt(&h.lake_config_as(&namespace, "bob", Some(&bob_token)))
                .await??;
            let error = bob
                .query_one(
                    &format!("SELECT lakesoul_rebuild_index('{custom}', 'all')"),
                    &[],
                )
                .await
                .expect_err("a read-only user must not rebuild another table's indexes");
            ensure!(
                error
                    .as_db_error()
                    .is_some_and(|db| db.message().contains("permission denied")),
                "schema lost before authorization: {error}"
            );

            alice.batch_execute(&format!("DROP TABLE {custom}")).await?;
            alice
                .batch_execute(&format!("DROP SCHEMA {schema}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// Index declaration, rebuild and the index UDFs must be scoped to the table
/// the PostgreSQL catalog resolved, not to `(namespace, bare table name)`.
/// `public.vt` and `marts.vt` are different tables even though the metadata
/// name lookup cannot tell them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_index_declaration_is_table_scoped() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let suffix = uuid::Uuid::new_v4().simple().to_string();
            let schema = format!("idx_marts_{suffix}");
            let table = format!("vt_{suffix}");
            let public = format!("public.{table}");
            let custom = format!("{schema}.{table}");

            h.lake
                .batch_execute(&format!("CREATE SCHEMA {schema}"))
                .await?;
            for target in [&public, &custom] {
                h.lake
                    .batch_execute(&format!(
                        "CREATE TABLE {target} (\
                           id BIGINT NOT NULL PRIMARY KEY,\
                           embedding vector(4))"
                    ))
                    .await?;
            }

            h.lake
                .batch_execute(&format!(
                    "CREATE INDEX {schema}_vec ON {custom} USING ivfflat (embedding)"
                ))
                .await?;

            let public_info = h
                .meta()
                .get_table_info_by_schema_and_table_name(
                    &table,
                    &h.lake_namespace,
                    "public",
                )
                .await?
                .expect("public table");
            let custom_info = h
                .meta()
                .get_table_info_by_schema_and_table_name(
                    &table,
                    &h.lake_namespace,
                    &schema,
                )
                .await?
                .expect("custom table");
            ensure!(
                custom_info.properties.contains("vector_index_columns"),
                "CREATE INDEX must declare the custom-schema table: {}",
                custom_info.properties
            );
            ensure!(
                !public_info.properties.contains("vector_index_columns"),
                "CREATE INDEX on {custom} must not touch {public}: {}",
                public_info.properties
            );

            // REINDEX and the SQL UDF resolve the same identity.
            h.lake
                .batch_execute(&format!("REINDEX TABLE {custom}"))
                .await?;
            h.lake
                .query_one(
                    &format!("SELECT lakesoul_rebuild_index('{custom}', 'all')"),
                    &[],
                )
                .await?;
            // The drop UDF is also table-scoped; dry-run keeps the
            // declaration while still resolving the custom table.
            h.lake
                .query_one(
                    &format!(
                        "SELECT lakesoul_drop_vector_index(\
                           '{custom}', '{}', 'embedding', true, false, \
                           0.0, true, true)",
                        h.lake_namespace
                    ),
                    &[],
                )
                .await?;
            let public_after = h
                .meta()
                .get_table_info_by_schema_and_table_name(
                    &table,
                    &h.lake_namespace,
                    "public",
                )
                .await?
                .expect("public table");
            ensure!(
                !public_after.properties.contains("vector_index_columns"),
                "REINDEX/rebuild on {custom} must not declare {public}: {}",
                public_after.properties
            );

            h.lake
                .batch_execute(&format!("DROP TABLE {custom}"))
                .await?;
            h.lake
                .batch_execute(&format!("DROP TABLE {public}"))
                .await?;
            h.lake
                .batch_execute(&format!("DROP SCHEMA {schema}"))
                .await?;
            Ok(())
        })
    })
    .await
}

/// Dropping a table at a path must not leave drop tombstones that block a
/// recreated table's inline index build.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_tombstone_does_not_block_table_recreate() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let table = "index_tombstone_docs";
            let create = format!(
                "CREATE TABLE {table} (\
                   id BIGINT NOT NULL PRIMARY KEY,\
                   body TEXT,\
                   embedding vector(4))\
                 WITH (vector_index_columns = '[{{\"column\":\"embedding\",\"dim\":4}}]',\
                       text_index_columns = '[{{\"column\":\"body\"}}]')"
            );
            h.lake.batch_execute(&create).await?;
            h.lake
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES \
                       (1, 'apple apple banana', '[1,0,0,0]'),\
                       (2, 'banana cherry', '[0,1,0,0]')"
                ))
                .await?;
            // Vector and text index maintenance are deferred-only; run the
            // same verified maintenance passes a worker would before checking
            // that the recreated table's indexes can be rebuilt.
            h.catch_up_vector_index(table).await?;
            h.catch_up_text_index(table).await?;
            let identity = h.table_identity(table).await?;
            let path = identity
                .table_path
                .strip_prefix("file://")
                .unwrap_or(&identity.table_path)
                .trim_end_matches('/');
            let pattern = format!("{path}/");
            let shards: i64 = h
                .reference
                .query_one(
                    "SELECT count(*) FROM public.index_shard \
                     WHERE left(index_prefix, length($1)) = $1",
                    &[&pattern],
                )
                .await?
                .get(0);
            ensure!(shards >= 2, "expected vector and text shards, got {shards}");

            h.lake
                .batch_execute(&format!("DROP INDEX {table}_embedding_idx"))
                .await?;
            h.lake
                .batch_execute(&format!("DROP INDEX {table}_body_idx"))
                .await?;
            h.lake
                .batch_execute(&format!("DROP TABLE {table}"))
                .await?;

            let tombstones: i64 = h
                .reference
                .query_one(
                    "SELECT count(*) FROM public.index_drop \
                     WHERE left(index_prefix, length($1)) = $1",
                    &[&pattern],
                )
                .await?
                .get(0);
            ensure!(
                tombstones == 0,
                "DROP TABLE left {tombstones} index tombstones under {pattern}"
            );
            h.lake.batch_execute(&create).await?;
            h.lake
                .batch_execute(&format!(
                    "INSERT INTO {table} VALUES \
                       (1, 'apple apple banana', '[1,0,0,0]'),\
                       (2, 'banana cherry', '[0,1,0,0]')"
                ))
                .await
                .map_err(|error| {
                    anyhow::anyhow!(
                        "recreated table insert failed with {tombstones} stale tombstones: {error}"
                    )
                })?;
            h.catch_up_vector_index(table).await?;
            h.catch_up_text_index(table).await?;
            let rebuilt: Vec<(String, i64)> = h
                .reference
                .query(
                    "SELECT kind, count(*) FROM public.index_shard \
                     WHERE left(index_prefix, length($1)) = $1 \
                     GROUP BY kind ORDER BY kind",
                    &[&pattern],
                )
                .await?
                .into_iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect();
            ensure!(
                rebuilt.iter().any(|(kind, count)| kind == "vector" && *count > 0)
                    && rebuilt.iter().any(|(kind, count)| kind == "text" && *count > 0),
                "recreated table did not rebuild both indexes: {rebuilt:?}"
            );
            Ok(())
        })
    })
    .await
}
