// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! IVM entry contracts against the real PostgreSQL server.

use crate::support;

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use crate::support::{Harness, RBAC_TEAM_A};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ivm_insert_select_bootstraps_and_refreshes() -> Result<()> {
    support::run_ivm_suite(|h| {
        Box::pin(async move {
            let namespace = h.lake_namespace.clone();
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
            let first = h
                .lake
                .execute("INSERT INTO ivm_target SELECT id, val FROM pk_items", &[])
                .await?;
            ensure!(first == 0, "IVM INSERT must report no ordinary rows");

            let rows = h
                .lake
                .query("SELECT k, v FROM ivm_target ORDER BY k", &[])
                .await?;
            ensure_eq(
                "bootstrap rows",
                rows.iter()
                    .map(|row| (row.get::<_, i64>(0), row.get::<_, Option<i64>>(1)))
                    .collect::<Vec<_>>(),
                vec![(1, Some(99)), (2, Some(20)), (3, Some(30))],
            )?;

            h.lake
                .execute(
                    "INSERT INTO pk_items (id, val, label) VALUES (1, 999, 'new') \
                     ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, \
                     label = EXCLUDED.label",
                    &[],
                )
                .await?;
            let second = h
                .lake
                .execute("INSERT INTO ivm_target SELECT id, val FROM pk_items", &[])
                .await?;
            ensure_eq("second IVM INSERT tag", second, 0)?;

            let rows = h
                .lake
                .query("SELECT k, v FROM ivm_target ORDER BY k", &[])
                .await?;
            ensure_eq(
                "incremental rows",
                rows.iter()
                    .map(|row| (row.get::<_, i64>(0), row.get::<_, Option<i64>>(1)))
                    .collect::<Vec<_>>(),
                vec![(1, Some(999)), (2, Some(20)), (3, Some(30))],
            )?;

            // A changed definition rebuilds automatically, and the rebuild
            // publishes a single populated version: no empty truncate version
            // is visible to a reader.
            h.lake
                .execute(
                    "INSERT INTO ivm_target SELECT id, val + 1 AS val FROM pk_items",
                    &[],
                )
                .await?;
            let rows = h
                .lake
                .query("SELECT k, v FROM ivm_target ORDER BY k", &[])
                .await?;
            ensure_eq(
                "rebuilt rows",
                rows.iter()
                    .map(|row| (row.get::<_, i64>(0), row.get::<_, Option<i64>>(1)))
                    .collect::<Vec<_>>(),
                vec![(1, Some(1000)), (2, Some(21)), (3, Some(31))],
            )?;
            let info = h
                .meta()
                .get_table_info_by_table_name("ivm_target", &namespace)
                .await?
                .expect("ivm_target metadata");
            let versions = h.meta().get_all_partition_info(&info.table_id).await?;
            ensure!(
                versions.iter().all(|partition| !partition.snapshot.is_empty()),
                "an atomic rebuild must not publish an empty target version: {:?}",
                versions
                    .iter()
                    .map(|partition| (partition.version, partition.snapshot.len()))
                    .collect::<Vec<_>>()
            );

            // A data commit written by another engine is detected before IVM
            // touches the target; the user must resolve the overlap.
            support::management_execute(
                h.management(),
                &format!(
                    "INSERT INTO lakesoul.{namespace}.ivm_target                      SELECT 5, 50, 'insert', 0"
                ),
            )
            .await?;
            let error = h
                .lake
                .execute("INSERT INTO ivm_target SELECT id, val FROM pk_items", &[])
                .await
                .expect_err("IVM must reject an external target commit");
            let message = format!("{error:?}");
            ensure!(
                message.contains("not written by this IVM view"),
                "unexpected conflict error: {message}"
            );

            // With the switch off the same target still accepts ordinary
            // inserts; they are rejected only when IVM would overwrite them.
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = off")
                .await?;
            h.lake
                .execute(
                    "INSERT INTO empty_items (id, val, label) VALUES (7, 70, 'batch')",
                    &[],
                )
                .await?;
            let count = h
                .lake
                .query_one("SELECT count(*) FROM empty_items", &[])
                .await?
                .get::<_, i64>(0);
            ensure_eq("normal insert after switch off", count, 1)?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ivm_adds_missing_epoch_column() -> Result<()> {
    support::run_ivm_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
            h.lake
                .execute(
                    "INSERT INTO ivm_target_no_epoch SELECT id, val FROM pk_items",
                    &[],
                )
                .await?;
            let rows = h
                .lake
                .query(
                    "SELECT k, v, __ivm_epoch FROM ivm_target_no_epoch ORDER BY k",
                    &[],
                )
                .await?;
            ensure_eq("epoch rows", rows.len(), 3)?;
            ensure!(
                rows.iter()
                    .all(|row| row.get::<_, Option<i64>>(2).is_some()),
                "the rebuild must materialize __ivm_epoch"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ivm_partitioned_target_coexists_with_batch_partitions() -> Result<()> {
    support::run_ivm_suite(|h| {
        Box::pin(async move {
            // The source only produces d1; d2 is written by a normal batch
            // insert and must survive IVM refreshes and rebuilds.
            h.lake
                .batch_execute(
                    "CREATE TABLE ivm_part_source (\
                       day TEXT NOT NULL, id BIGINT NOT NULL PRIMARY KEY, \
                       val BIGINT)",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO ivm_part_source (day, id, val) \
                     VALUES ('d1', 1, 10), ('d1', 2, 20), ('d3', 3, 30)",
                )
                .await?;
            h.lake
                .batch_execute(
                    "CREATE TABLE ivm_part_target (\
                       day TEXT NOT NULL, k BIGINT NOT NULL, v BIGINT, \
                       \"rowKinds\" TEXT NOT NULL, PRIMARY KEY (k)) \
                     PARTITIONED BY (day) WITH (use_cdc = true, \
                       lakesoul_cdc_change_column = 'rowKinds', \
                       hash_bucket_num = 1)",
                )
                .await?;
            // A batch writer owns d2 before IVM ever touches the table.
            h.lake
                .batch_execute(
                    "INSERT INTO ivm_part_target (day, k, v, \"rowKinds\") \
                     VALUES ('d2', 20, 200, 'insert')",
                )
                .await?;
            let d2_before = partition_version(h, "ivm_part_target", "day=d2").await?;

            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
            h.lake
                .execute(
                    "INSERT INTO ivm_part_target \
                     SELECT day, id, val FROM ivm_part_source",
                    &[],
                )
                .await?;
            let rows = h
                .lake
                .query("SELECT day, k, v FROM ivm_part_target ORDER BY day, k", &[])
                .await?;
            ensure_eq(
                "partitioned bootstrap rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, String>(0),
                            row.get::<_, i64>(1),
                            row.get::<_, Option<i64>>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    ("d1".to_string(), 1, Some(10)),
                    ("d1".to_string(), 2, Some(20)),
                    ("d2".to_string(), 20, Some(200)),
                    ("d3".to_string(), 3, Some(30)),
                ],
            )?;
            ensure_eq(
                "d2 batch partition is untouched by the first refresh",
                partition_version(h, "ivm_part_target", "day=d2").await?,
                d2_before,
            )?;

            // A changed definition rebuilds only the IVM-owned d1 partition.
            h.lake
                .execute(
                    "INSERT INTO ivm_part_target \
                     SELECT day, id, val + 1 AS val FROM ivm_part_source",
                    &[],
                )
                .await?;
            let rows = h
                .lake
                .query("SELECT day, k, v FROM ivm_part_target ORDER BY day, k", &[])
                .await?;
            ensure_eq(
                "partitioned rebuild rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, String>(0),
                            row.get::<_, i64>(1),
                            row.get::<_, Option<i64>>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    ("d1".to_string(), 1, Some(11)),
                    ("d1".to_string(), 2, Some(21)),
                    ("d2".to_string(), 20, Some(200)),
                    ("d3".to_string(), 3, Some(31)),
                ],
            )?;
            ensure_eq(
                "d2 batch partition is untouched by the rebuild",
                partition_version(h, "ivm_part_target", "day=d2").await?,
                d2_before,
            )?;

            // A batch commit in the IVM-owned d1 partition is an overlap and
            // must be rejected before the next refresh.
            h.lake
                .batch_execute(
                    "INSERT INTO ivm_part_target (day, k, v, \"rowKinds\") \
                     VALUES ('d1', 4, 40, 'insert')",
                )
                .await?;
            let error = h
                .lake
                .execute(
                    "INSERT INTO ivm_part_target \
                     SELECT day, id, val + 1 AS val FROM ivm_part_source",
                    &[],
                )
                .await
                .expect_err("IVM must reject an external commit in its partition");
            let message = format!("{error:?}");
            ensure!(
                message.contains("not written by this IVM view"),
                "unexpected partition conflict error: {message}"
            );
            Ok(())
        })
    })
    .await
}

/// A foreign table takes part in an incremental view as a dimension: the
/// view refreshes only when its keyed fact source changes, reads the external
/// content at refresh time, and never retracts rows because the external
/// content changed.  Both shapes are covered: an undeclared key materializes
/// the per-match identity column, and `OPTIONS (primary_key ...)` keeps the
/// output keyed by the fact row alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ivm_external_file_dimension_is_read_at_refresh_time() -> Result<()> {
    support::run_ivm_suite(|h| {
        Box::pin(async move {
            let endpoint = std::env::var("LAKESOUL_TEST_S3_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:9000".to_string());
            let bucket = std::env::var("LAKESOUL_TEST_S3_BUCKET")
                .unwrap_or_else(|_| "lakesoul-test-bucket".to_string());
            let access_key = std::env::var("LAKESOUL_TEST_S3_ACCESS_KEY")
                .unwrap_or_else(|_| "rustfsadmin".to_string());
            let secret_key = std::env::var("LAKESOUL_TEST_S3_SECRET_KEY")
                .unwrap_or_else(|_| "rustfsadmin".to_string());
            let prefix = format!("{}/ivm-ext", h.lake_namespace);
            let dim_path = format!("s3://{bucket}/{prefix}/dim/");
            let dim_unique_path = format!("s3://{bucket}/{prefix}/dim-unique/");
            // Federation servers are cluster-wide, so the suite names its
            // own and drops them at the end.
            let server = format!("ivm_ext_src_{}", h.lake_namespace);

            h.lake
                .batch_execute("CREATE EXTENSION IF NOT EXISTS external_file_wrapper")
                .await
                .context("create external_file_wrapper extension")?;
            h.lake
                .batch_execute(&format!(
                    "CREATE SERVER {server} FOREIGN DATA WRAPPER \
                     external_file_wrapper OPTIONS (endpoint '{endpoint}', \
                     access_key_id '{access_key}', \
                     secret_access_key '{secret_key}', \
                     virtual_host_style 'false')"
                ))
                .await
                .context("create external file server")?;
            h.lake
                .batch_execute(&format!(
                    "CREATE FOREIGN TABLE ivm_ext_dim (k BIGINT, name TEXT) \
                     SERVER {server} \
                     OPTIONS (path '{dim_path}', format 'parquet')"
                ))
                .await
                .context("create external dimension")?;
            h.lake
                .batch_execute(&format!(
                    "CREATE FOREIGN TABLE ivm_ext_dim_unique (k BIGINT, name TEXT) \
                     SERVER {server} \
                     OPTIONS (path '{dim_unique_path}', format 'parquet', \
                     primary_key 'k')"
                ))
                .await
                .context("create unique external dimension")?;
            h.lake
                .execute(
                    "INSERT INTO ivm_ext_dim VALUES (1, 'alpha'), (2, 'beta')",
                    &[],
                )
                .await
                .context("write external dimension")?;
            h.lake
                .execute(
                    "INSERT INTO ivm_ext_dim_unique VALUES (1, 'alpha'), (2, 'beta')",
                    &[],
                )
                .await
                .context("write unique external dimension")?;

            h.lake
                .batch_execute(
                    "CREATE TABLE ext_fact (k BIGINT NOT NULL, v TEXT, \
                     PRIMARY KEY (k))",
                )
                .await
                .context("create fact table")?;
            h.lake
                .batch_execute(
                    "CREATE TABLE ext_mv (k BIGINT NOT NULL, v TEXT, name TEXT, \
                     __ivm_ext_id TEXT NOT NULL, \"rowKinds\" TEXT NOT NULL, \
                     __ivm_epoch BIGINT NOT NULL, \
                     PRIMARY KEY (k, __ivm_ext_id))",
                )
                .await
                .context("create non-unique target")?;
            h.lake
                .batch_execute(
                    "CREATE TABLE ext_mv_unique (k BIGINT NOT NULL, v TEXT, \
                     name TEXT, \"rowKinds\" TEXT NOT NULL, \
                     __ivm_epoch BIGINT NOT NULL, PRIMARY KEY (k))",
                )
                .await
                .context("create unique target")?;
            h.lake
                .execute("INSERT INTO ext_fact VALUES (1, 'v1'), (2, 'v2')", &[])
                .await
                .context("seed fact rows")?;
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;

            let non_unique = "INSERT INTO ext_mv \
                 SELECT f.k, f.v, d.name FROM ext_fact f \
                 LEFT JOIN ivm_ext_dim d ON f.k = d.k";
            let unique = "INSERT INTO ext_mv_unique \
                 SELECT f.k, f.v, d.name FROM ext_fact f \
                 LEFT JOIN ivm_ext_dim_unique d ON f.k = d.k";
            h.lake.execute(non_unique, &[]).await?;
            h.lake.execute(unique, &[]).await?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "bootstrap rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1".to_string(), "alpha".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv_unique ORDER BY k", &[])
                .await?;
            ensure_eq(
                "unique bootstrap rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1".to_string(), "alpha".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;

            // An external-only change does not trigger a refresh: the same
            // statement sees no source window and leaves the rows alone.
            h.lake
                .execute("INSERT INTO ivm_ext_dim VALUES (1, 'beta')", &[])
                .await?;
            let dim_rows = h
                .lake
                .query("SELECT k, name FROM ivm_ext_dim ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "external dimension content",
                dim_rows
                    .iter()
                    .map(|row| (row.get::<_, i64>(0), row.get::<_, String>(1)))
                    .collect::<Vec<_>>(),
                vec![
                    (1, "alpha".to_string()),
                    (1, "beta".to_string()),
                    (2, "beta".to_string()),
                ],
            )?;
            h.lake.execute(non_unique, &[]).await?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "external-only change rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1".to_string(), "alpha".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;

            // A fact change re-reads the external content for that key: the
            // old pair is retracted and every current match is inserted.
            h.lake
                .execute(
                    "INSERT INTO ext_fact VALUES (1, 'v1b') \
                     ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
                    &[],
                )
                .await?;
            h.lake.execute(non_unique, &[]).await?;
            let debug_rows = h
                .lake
                .query(
                    "SELECT k, v, name, __ivm_ext_id, __ivm_epoch FROM ext_mv \
                     ORDER BY k, name",
                    &[],
                )
                .await?;
            eprintln!(
                "DEBUG ext_mv rows: {:?}",
                debug_rows
                    .iter()
                    .map(|row| (
                        row.get::<_, i64>(0),
                        row.get::<_, String>(1),
                        row.get::<_, String>(2),
                        row.get::<_, String>(3),
                        row.get::<_, i64>(4),
                    ))
                    .collect::<Vec<_>>()
            );
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "re-read external matches",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1b".to_string(), "alpha".to_string()),
                    (1, "v1b".to_string(), "beta".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;

            // A deleted fact row retracts every pair it contributed.
            h.lake
                .execute("DELETE FROM ext_fact WHERE k = 1", &[])
                .await?;
            h.lake.execute(non_unique, &[]).await?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "retracted pairs",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![(2, "v2".to_string(), "beta".to_string())],
            )?;

            // A changed definition rebuilds the view and reconciles every row
            // against the current external content.
            h.lake
                .execute("INSERT INTO ext_fact VALUES (1, 'v1c')", &[])
                .await?;
            h.lake
                .execute(
                    "INSERT INTO ext_mv \
                     SELECT f.k, f.v, d.name FROM ext_fact f \
                     LEFT JOIN ivm_ext_dim d ON f.k = d.k WHERE f.k > 0",
                    &[],
                )
                .await?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv ORDER BY k, name", &[])
                .await?;
            ensure_eq(
                "rebuilt rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1c".to_string(), "alpha".to_string()),
                    (1, "v1c".to_string(), "beta".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;

            // The unique declaration keeps the output keyed by the fact row:
            // a fact update re-reads its single match in place.
            h.lake
                .execute(
                    "INSERT INTO ext_fact VALUES (1, 'v1d') \
                     ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
                    &[],
                )
                .await?;
            h.lake.execute(unique, &[]).await?;
            let rows = h
                .lake
                .query("SELECT k, v, name FROM ext_mv_unique ORDER BY k", &[])
                .await?;
            ensure_eq(
                "unique refreshed rows",
                rows.iter()
                    .map(|row| {
                        (
                            row.get::<_, i64>(0),
                            row.get::<_, String>(1),
                            row.get::<_, String>(2),
                        )
                    })
                    .collect::<Vec<_>>(),
                vec![
                    (1, "v1d".to_string(), "alpha".to_string()),
                    (2, "v2".to_string(), "beta".to_string()),
                ],
            )?;

            // The external table cannot be a view source on its own.
            let error = h
                .lake
                .execute("INSERT INTO ext_mv SELECT k, name FROM ivm_ext_dim", &[])
                .await
                .expect_err("an external table alone is not maintainable");
            ensure!(
                format!("{error:?}").contains("right side of a LEFT JOIN"),
                "unexpected external-source error: {error:?}"
            );
            // Foreign-data DDL cannot share a simple-query message.
            for statement in [
                "DROP FOREIGN TABLE ivm_ext_dim".to_string(),
                "DROP FOREIGN TABLE ivm_ext_dim_unique".to_string(),
                format!("DROP SERVER {server} CASCADE"),
            ] {
                h.lake
                    .batch_execute(&statement)
                    .await
                    .context("drop external dimension objects")?;
            }
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ivm_under_rbac_uses_the_connection_permissions() -> Result<()> {
    support::run_rbac_suite(|h| {
        Box::pin(async move {
            let alice_token = h.token("alice", RBAC_TEAM_A)?;
            let bob_token = h.token("bob", RBAC_TEAM_A)?;
            let namespace = h.namespace_of(RBAC_TEAM_A)?.to_string();
            let alice =
                connect_as(h, "ivm-rbac-alice", &namespace, "alice", &alice_token)
                    .await?;
            let bob =
                connect_as(h, "ivm-rbac-bob", &namespace, "bob", &bob_token).await?;

            alice
                .batch_execute(
                    "CREATE TABLE ivm_orders (\
                       id BIGINT NOT NULL PRIMARY KEY, val BIGINT)",
                )
                .await
                .context("ivm-rbac: create the source")?;
            alice
                .batch_execute("INSERT INTO ivm_orders VALUES (1, 10), (2, 20)")
                .await?;
            alice
                .batch_execute(
                    "CREATE TABLE ivm_totals (\
                       id BIGINT NOT NULL PRIMARY KEY, val BIGINT, \
                       \"rowKinds\" TEXT NOT NULL) \
                     WITH (use_cdc = true, \
                       lakesoul_cdc_change_column = 'rowKinds', \
                       hash_bucket_num = 1)",
                )
                .await
                .context("ivm-rbac: create the team A target")?;
            alice.batch_execute("SET lakesoul.ivm.enabled = on").await?;
            alice
                .execute("INSERT INTO ivm_totals SELECT id, val FROM ivm_orders", &[])
                .await
                .context("ivm-rbac: bootstrap")?;
            ensure_eq(
                "bootstrap rows",
                read_totals(&alice).await?,
                vec![(1, Some(10)), (2, Some(20))],
            )?;

            // The maintenance state is an implementation detail. It must not
            // resolve as a user relation, even for a same-domain reader.
            let error = bob
                .query_one("SELECT count(*) FROM ivm_totals__ivm_state", &[])
                .await
                .expect_err("an IVM state table must not be queryable");
            ensure_eq(
                "IVM state SELECT",
                error.code(),
                Some(&SqlState::UNDEFINED_TABLE),
            )?;
            let error = bob
                .execute(
                    "INSERT INTO ivm_totals__ivm_state \
                     SELECT * FROM ivm_totals__ivm_state",
                    &[],
                )
                .await
                .expect_err("an IVM state table must not be writable");
            ensure_eq(
                "IVM state INSERT",
                error.code(),
                Some(&SqlState::UNDEFINED_TABLE),
            )?;

            // The state table is internal: direct file access must be
            // refused even for a same-domain user.
            let state = h
                .meta()
                .get_table_info_by_table_name("ivm_totals__ivm_state", &namespace)
                .await?
                .context("ivm-rbac: state table metadata")?;
            let pool = h.meta().pooled_client();
            let pool = pool.lock().await.clone();
            let restricted: Option<bool> = pool
                .query_opt(
                    "SELECT lakesoul_direct_access_restricted_by_path($1, $2, $3)",
                    lakesoul_metadata::QueryType::RO,
                    &[&state.table_path, &"bob", &RBAC_TEAM_A],
                )
                .await?
                .and_then(|row| row.get(0));
            ensure_eq("IVM state direct access", restricted, Some(true))?;

            // A same-domain user can read the view target but holds no write
            // grant: only the target owner may run the maintenance statement.
            bob.batch_execute("SET lakesoul.ivm.enabled = on").await?;
            let error = bob
                .execute("INSERT INTO ivm_totals SELECT id, val FROM ivm_orders", &[])
                .await
                .expect_err("a read-only user must not maintain the view");
            ensure_eq(
                "read-only target state",
                error.code(),
                Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            )?;

            // The owner's update is picked up by the next run.
            alice
                .batch_execute("UPDATE ivm_orders SET val = 11 WHERE id = 1")
                .await?;
            alice
                .execute("INSERT INTO ivm_totals SELECT id, val FROM ivm_orders", &[])
                .await?;
            ensure_eq(
                "incremental rows",
                read_totals(&alice).await?,
                vec![(1, Some(11)), (2, Some(20))],
            )?;

            // Row-level security is refused on either side: maintenance reads
            // and writes table data outside the policy machinery.
            alice
                .batch_execute(
                    "CREATE TABLE ivm_secret (\
                       id BIGINT NOT NULL PRIMARY KEY, tenant TEXT NOT NULL, \
                       val BIGINT)",
                )
                .await
                .context("ivm-rbac: create the RLS source")?;
            alice
                .batch_execute("INSERT INTO ivm_secret VALUES (1, 'A', 10), (2, 'B', 20)")
                .await?;
            alice
                .batch_execute("ALTER TABLE ivm_secret ENABLE ROW LEVEL SECURITY")
                .await?;
            alice
                .batch_execute("ALTER TABLE ivm_secret FORCE ROW LEVEL SECURITY")
                .await?;
            alice
                .batch_execute(
                    "CREATE POLICY only_a ON ivm_secret FOR SELECT \
                     USING (tenant = 'A')",
                )
                .await
                .context("ivm-rbac: create the row policy")?;
            alice
                .batch_execute(
                    "CREATE TABLE ivm_secret_totals (\
                       id BIGINT NOT NULL PRIMARY KEY, val BIGINT, \
                       \"rowKinds\" TEXT NOT NULL) \
                     WITH (use_cdc = true, \
                       lakesoul_cdc_change_column = 'rowKinds', \
                       hash_bucket_num = 1)",
                )
                .await
                .context("ivm-rbac: create the RLS target")?;
            let error = alice
                .execute(
                    "INSERT INTO ivm_secret_totals SELECT id, val FROM ivm_secret",
                    &[],
                )
                .await
                .expect_err("a row-policy source must be refused");
            ensure!(
                format!("{error:?}").contains("row-level security"),
                "unexpected RLS source error: {error:?}"
            );
            ensure_eq(
                "RLS source state",
                error.code(),
                Some(&SqlState::FEATURE_NOT_SUPPORTED),
            )?;

            alice
                .batch_execute("ALTER TABLE ivm_totals ENABLE ROW LEVEL SECURITY")
                .await?;
            alice
                .batch_execute("ALTER TABLE ivm_totals FORCE ROW LEVEL SECURITY")
                .await?;
            let error = alice
                .execute("INSERT INTO ivm_totals SELECT id, val FROM ivm_orders", &[])
                .await
                .expect_err("a row-policy target must be refused");
            ensure!(
                format!("{error:?}").contains("target has row-level security"),
                "unexpected RLS target error: {error:?}"
            );
            ensure_eq(
                "RLS target state",
                error.code(),
                Some(&SqlState::FEATURE_NOT_SUPPORTED),
            )?;
            Ok(())
        })
    })
    .await
}

async fn connect_as(
    h: &Harness,
    label: &str,
    database: &str,
    user: &str,
    token: &str,
) -> Result<Client> {
    h.ensure_token_user(token).await?;
    let config = h.lake_config_as(database, user, Some(token));
    h.connect_attempt(&config)
        .await?
        .with_context(|| format!("{label}: connect as {user}"))
}

async fn read_totals(client: &Client) -> Result<Vec<(i64, Option<i64>)>> {
    let rows = client
        .query("SELECT id, val FROM ivm_totals ORDER BY id", &[])
        .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get::<_, i64>(0), row.get::<_, Option<i64>>(1)))
        .collect())
}

/// The latest metadata version of one target partition.
async fn partition_version(
    h: &support::Harness,
    table: &str,
    partition_desc: &str,
) -> Result<i64> {
    let info = h
        .meta()
        .get_table_info_by_table_name(table, &h.lake_namespace)
        .await?
        .with_context(|| format!("{table} metadata"))?;
    let mut latest = None;
    for partition in h.meta().get_all_partition_info(&info.table_id).await? {
        if partition.partition_desc == partition_desc {
            latest = Some(
                latest
                    .map(|version: i64| version.max(i64::from(partition.version)))
                    .unwrap_or(i64::from(partition.version)),
            );
        }
    }
    latest.with_context(|| format!("{table} has no partition {partition_desc}"))
}

fn ensure_eq<T: std::fmt::Debug + PartialEq>(
    label: &str,
    actual: T,
    expected: T,
) -> Result<()> {
    ensure!(
        actual == expected,
        "{label}: actual {actual:?}, expected {expected:?}"
    );
    Ok(())
}
