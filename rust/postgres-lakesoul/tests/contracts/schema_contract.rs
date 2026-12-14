// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Schema-qualified write contracts against the real server.
//!
//! A PostgreSQL schema is a PG-only grouping inside one LakeSoul namespace.
//! The same table name may therefore exist in `public` and in a custom schema,
//! and every write must keep the schema the catalog resolved. These cases
//! guard the physical DML target and the CTAS target: both used to lose the
//! schema and write the same-named public table.

use std::pin::pin;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::SinkExt;

use crate::support;
use crate::support::Harness;

macro_rules! ensure_eq {
    ($left:expr, $right:expr $(, $($arg:tt)+)?) => {
        ensure!($left == $right $(, $($arg)+)?)
    };
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_contract() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { scenarios(h).await })).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_registry_contract() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { registry_scenarios(h).await })).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_transaction_contract() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { transaction_scenarios(h).await })).await
}

/// An empty schema is visible to connections opened after CREATE SCHEMA, and
/// a long-lived connection discovers a peer-created schema through the
/// refreshed snapshot.
async fn registry_scenarios(h: &Harness) -> Result<()> {
    // This connection is opened before either schema exists.
    command(h, "CREATE SCHEMA registry_schema").await?;
    let peer = h.connect_lake().await?;
    ensure_eq!(
        scalar(
            &peer,
            "SELECT count(*) FROM pg_namespace \
             WHERE nspname = 'registry_schema'"
        )
        .await?,
        1,
        "a new connection must see the empty registered schema"
    );

    command_client(&peer, "CREATE TABLE registry_schema.t (id INT PRIMARY KEY)").await?;
    command_client(&peer, "INSERT INTO registry_schema.t VALUES (1)").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM registry_schema.t").await?,
        1,
        "the original connection reads the peer-created table"
    );
    ensure_eq!(
        scalar(
            &h.lake,
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_schema = 'registry_schema' AND table_name = 't'"
        )
        .await?,
        1,
        "the shared snapshot lists a peer-created table"
    );

    // The original connection does not know this schema yet; the shared
    // snapshot refreshes it within the catalog interval.
    command_client(&peer, "CREATE SCHEMA registry_late").await?;
    tokio::time::sleep(Duration::from_secs(6)).await;
    command_client(&h.lake, "CREATE TABLE registry_late.a (id INT)").await?;
    command_client(&h.lake, "INSERT INTO registry_late.a VALUES (2)").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM registry_late.a").await?,
        1,
        "the long-lived connection can use the discovered schema"
    );
    ensure_eq!(
        scalar(
            &h.lake,
            "SELECT count(*) FROM information_schema.schemata \
             WHERE schema_name IN ('registry_schema', 'registry_late')"
        )
        .await?,
        2,
        "the refreshed snapshot exposes both schemas"
    );

    command_client(&peer, "DROP TABLE registry_schema.t").await?;
    command_client(&h.lake, "DROP TABLE registry_late.a").await?;
    command_client(&h.lake, "DROP SCHEMA registry_schema").await?;
    command_client(&h.lake, "DROP SCHEMA registry_late").await?;

    let fresh = h.connect_lake().await?;
    ensure_eq!(
        scalar(
            &fresh,
            "SELECT count(*) FROM pg_namespace \
             WHERE nspname IN ('registry_schema', 'registry_late')"
        )
        .await?,
        0,
        "dropped schemas must not be seeded into a new connection"
    );
    Ok(())
}

/// `CREATE SCHEMA` and `DROP SCHEMA` follow the block's lifecycle: a
/// rollback leaves no schema, a savepoint discards later schema DDL, and a
/// commit publishes the schema together with its tables and views.
async fn transaction_scenarios(h: &Harness) -> Result<()> {
    let result = async {
        command(h, "CREATE SCHEMA txn_kept").await?;

        // CREATE SCHEMA and its table disappear with ROLLBACK.
        command(h, "BEGIN").await?;
        command(h, "CREATE SCHEMA txn_rollback").await?;
        command(h, "CREATE TABLE txn_rollback.t (id INT PRIMARY KEY)").await?;
        command(h, "INSERT INTO txn_rollback.t VALUES (1)").await?;
        let isolation_peer = h.connect_lake().await?;
        ensure_eq!(
            scalar(
                &isolation_peer,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_rollback'"
            )
            .await?,
            0,
            "another connection must not see an uncommitted schema"
        );
        ensure_eq!(
            scalar(
                &isolation_peer,
                "SELECT count(*) FROM information_schema.tables \
                 WHERE table_schema = 'txn_rollback' AND table_name = 't'"
            )
            .await?,
            0,
            "another connection must not see an uncommitted schema table"
        );
        command(h, "ROLLBACK").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_rollback'"
            )
            .await?,
            0,
            "a rolled-back CREATE SCHEMA must leave no schema"
        );
        expect_sqlstate(
            h,
            "CREATE TABLE txn_rollback.t (id INT)",
            "3F000",
            "the rolled-back schema must not resolve",
        )
        .await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_kept'"
            )
            .await?,
            1,
            "the rollback must not touch an earlier schema"
        );

        // DROP + CREATE of the same published schema is a net no-op, and a
        // table can be created in it before COMMIT.
        command(h, "BEGIN").await?;
        command(h, "DROP SCHEMA txn_kept").await?;
        command(h, "CREATE SCHEMA txn_kept").await?;
        command(h, "CREATE TABLE txn_kept.t (id INT)").await?;
        command(h, "COMMIT").await?;
        ensure_eq!(
            scalar(&h.lake, "SELECT count(*) FROM txn_kept.t").await?,
            0,
            "DROP + CREATE SCHEMA must keep the schema published"
        );

        // ROLLBACK TO SAVEPOINT discards a schema and a table created after it.
        command(h, "BEGIN").await?;
        command(h, "SAVEPOINT before_schema").await?;
        command(h, "CREATE SCHEMA txn_savepoint").await?;
        command(h, "CREATE TABLE txn_savepoint.t (id INT PRIMARY KEY)").await?;
        command(h, "ROLLBACK TO SAVEPOINT before_schema").await?;
        command(h, "COMMIT").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_savepoint'"
            )
            .await?,
            0,
            "ROLLBACK TO SAVEPOINT must discard a schema created after it"
        );

        // A committed schema and its rows are visible to a new connection.
        command(h, "BEGIN").await?;
        command(h, "CREATE SCHEMA txn_commit").await?;
        command(h, "CREATE TABLE txn_commit.t (id INT PRIMARY KEY)").await?;
        command(h, "INSERT INTO txn_commit.t VALUES (7)").await?;
        command(h, "CREATE VIEW txn_commit.v AS SELECT 1 AS x").await?;
        command(h, "COMMIT").await?;
        let peer = h.connect_lake().await?;
        ensure_eq!(
            scalar(
                &peer,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_commit'"
            )
            .await?,
            1,
            "a committed schema must be visible to a new connection"
        );
        ensure_eq!(
            scalar(&peer, "SELECT count(*) FROM txn_commit.t").await?,
            1,
            "a table created with the schema in one block must be committed"
        );
        ensure_eq!(
            scalar(&peer, "SELECT count(*) FROM txn_commit.v").await?,
            1,
            "a view created with the schema in one block must be committed"
        );

        // Duplicate names follow PostgreSQL's CREATE SCHEMA rules.
        expect_sqlstate(
            h,
            "CREATE SCHEMA txn_commit",
            "42P06",
            "a duplicate CREATE SCHEMA must be rejected",
        )
        .await?;
        command(h, "CREATE SCHEMA IF NOT EXISTS txn_commit").await?;
        command(h, "BEGIN").await?;
        expect_sqlstate(
            h,
            "CREATE SCHEMA txn_commit",
            "42P06",
            "a duplicate CREATE SCHEMA inside a block must be rejected",
        )
        .await?;
        command(h, "ROLLBACK").await?;
        command(h, "BEGIN").await?;
        command(h, "CREATE SCHEMA IF NOT EXISTS txn_commit").await?;
        command(h, "COMMIT").await?;
        expect_sqlstate(
            h,
            "CREATE SCHEMA public",
            "42P06",
            "the public schema must not be recreated",
        )
        .await?;
        command(h, "CREATE SCHEMA IF NOT EXISTS public").await?;

        // A table created earlier in the block blocks DROP SCHEMA.
        command(h, "BEGIN").await?;
        command(h, "CREATE SCHEMA txn_pending").await?;
        command(h, "CREATE TABLE txn_pending.t (id INT)").await?;
        expect_sqlstate(
            h,
            "DROP SCHEMA txn_pending",
            "2BP01",
            "a pending table must block DROP SCHEMA",
        )
        .await?;
        command(h, "ROLLBACK").await?;

        // A table dropped earlier in the block no longer blocks the drop.
        command(h, "CREATE SCHEMA txn_drop").await?;
        command(h, "CREATE TABLE txn_drop.t (id INT)").await?;
        command(h, "BEGIN").await?;
        command(h, "DROP TABLE txn_drop.t").await?;
        command(h, "DROP SCHEMA txn_drop").await?;
        command(h, "COMMIT").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_drop'"
            )
            .await?,
            0,
            "DROP SCHEMA must succeed after the last table is dropped in the block"
        );

        // The same applies to a view dropped in the block.
        command(h, "CREATE SCHEMA txn_view").await?;
        command(h, "CREATE VIEW txn_view.v AS SELECT 1 AS x").await?;
        command(h, "BEGIN").await?;
        command(h, "DROP VIEW txn_view.v").await?;
        command(h, "DROP SCHEMA txn_view").await?;
        command(h, "COMMIT").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_view'"
            )
            .await?,
            0,
            "DROP SCHEMA must succeed after the last view is dropped in the block"
        );

        // DROP SCHEMA of several names is atomic: a non-empty one rejects all.
        command(h, "CREATE SCHEMA txn_multi_a").await?;
        command(h, "CREATE SCHEMA txn_multi_b").await?;
        command(h, "CREATE TABLE txn_multi_b.t (id INT)").await?;
        expect_sqlstate(
            h,
            "DROP SCHEMA txn_multi_a, txn_multi_b",
            "2BP01",
            "a non-empty schema must reject the whole DROP SCHEMA statement",
        )
        .await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace \
                 WHERE nspname IN ('txn_multi_a', 'txn_multi_b')"
            )
            .await?,
            2,
            "a failed multi-name DROP SCHEMA must not drop an earlier name"
        );
        command(h, "DROP TABLE txn_multi_b.t").await?;
        command(h, "DROP SCHEMA txn_multi_a, txn_multi_b").await?;

        // A schema dropped earlier in the block is gone for later statements.
        command(h, "CREATE SCHEMA txn_double").await?;
        command(h, "BEGIN").await?;
        command(h, "DROP SCHEMA txn_double").await?;
        expect_sqlstate(
            h,
            "DROP SCHEMA txn_double",
            "3F000",
            "a schema dropped earlier in the block must not exist",
        )
        .await?;
        command(h, "ROLLBACK").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_double'"
            )
            .await?,
            1,
            "ROLLBACK must restore the schema after a failed block"
        );

        // DROP SCHEMA itself rolls back.
        command(h, "CREATE SCHEMA txn_drop_rb").await?;
        command(h, "BEGIN").await?;
        command(h, "DROP SCHEMA txn_drop_rb").await?;
        command(h, "ROLLBACK").await?;
        ensure_eq!(
            scalar(
                &h.lake,
                "SELECT count(*) FROM pg_namespace WHERE nspname = 'txn_drop_rb'"
            )
            .await?,
            1,
            "a rolled-back DROP SCHEMA must restore the schema"
        );

        // IF EXISTS tolerates a missing schema; without it the name errors.
        command(h, "DROP SCHEMA IF EXISTS txn_missing").await?;
        expect_sqlstate(
            h,
            "DROP SCHEMA txn_missing",
            "3F000",
            "a missing schema must be reported",
        )
        .await?;

        // Local visibility inside the block: create, write and read in one go.
        command(h, "BEGIN").await?;
        command(h, "CREATE SCHEMA txn_local").await?;
        command(h, "CREATE TABLE txn_local.t (id INT PRIMARY KEY)").await?;
        command(h, "INSERT INTO txn_local.t VALUES (11)").await?;
        ensure_eq!(
            scalar(&h.lake, "SELECT count(*) FROM txn_local.t").await?,
            1,
            "later statements in the block must see the staged schema"
        );
        command(h, "ROLLBACK").await?;

        Ok(())
    }
    .await;
    cleanup_transaction_schemas(h).await;
    result
}

async fn cleanup_transaction_schemas(h: &Harness) {
    let Ok(client) = h.connect_lake().await else {
        return;
    };
    for (schema, table, view) in [
        ("txn_kept", Some("t"), None),
        ("txn_rollback", Some("t"), None),
        ("txn_savepoint", Some("t"), None),
        ("txn_commit", Some("t"), Some("v")),
        ("txn_pending", Some("t"), None),
        ("txn_drop", Some("t"), None),
        ("txn_view", None, Some("v")),
        ("txn_multi_a", None, None),
        ("txn_multi_b", Some("t"), None),
        ("txn_double", None, None),
        ("txn_drop_rb", None, None),
        ("txn_local", Some("t"), None),
    ] {
        if let Some(table) = table {
            let _ = client
                .simple_query(&format!("DROP TABLE IF EXISTS {schema}.{table}"))
                .await;
        }
        if let Some(view) = view {
            let _ = client
                .simple_query(&format!("DROP VIEW IF EXISTS {schema}.{view}"))
                .await;
        }
        let _ = client
            .simple_query(&format!("DROP SCHEMA IF EXISTS {schema}"))
            .await;
    }
}

async fn scenarios(h: &Harness) -> Result<()> {
    let result = async {
        schema_qualified_writes(h).await?;
        schema_qualified_ctas(h).await?;
        schema_qualified_reads(h).await?;
        Ok(())
    }
    .await;
    // The harness cleanup enumerates public names; drop the custom-schema
    // tables here so its drop-by-name pass does not see them as public misses.
    cleanup_marts(h).await;
    result
}

async fn cleanup_marts(h: &Harness) {
    for table in ["t", "c", "c_no_public", "c_fail", "c_commit", "read_t"] {
        let _ = h
            .lake
            .simple_query(&format!("DROP TABLE IF EXISTS marts.{table}"))
            .await;
    }
}

/// INSERT / UPDATE / upsert / COPY / DELETE / TRUNCATE keep `marts.t` on the
/// custom schema even when `public.t` has the same name.
async fn schema_qualified_writes(h: &Harness) -> Result<()> {
    command(h, "CREATE SCHEMA marts").await?;
    command(h, "CREATE TABLE public.t (id INT PRIMARY KEY, v TEXT)").await?;
    command(h, "CREATE TABLE marts.t (id INT PRIMARY KEY, v TEXT)").await?;

    command(h, "INSERT INTO public.t VALUES (1, 'public')").await?;
    command(h, "INSERT INTO marts.t VALUES (1, 'marts')").await?;
    command(h, "INSERT INTO marts.t VALUES (2, 'marts2')").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM public.t").await?,
        1,
        "public.t must not receive the custom-schema inserts"
    );
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.t").await?,
        2,
        "marts.t must receive its own inserts"
    );

    command(h, "UPDATE marts.t SET v = 'marts-updated' WHERE id = 1").await?;
    ensure_eq!(
        text(&h.lake, "SELECT v FROM public.t WHERE id = 1").await?,
        "public",
        "UPDATE must not touch public.t"
    );
    ensure_eq!(
        text(&h.lake, "SELECT v FROM marts.t WHERE id = 1").await?,
        "marts-updated",
        "UPDATE must write marts.t"
    );

    command(
        h,
        "INSERT INTO marts.t VALUES (1, 'upsert') \
         ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    )
    .await?;
    ensure_eq!(
        text(&h.lake, "SELECT v FROM public.t WHERE id = 1").await?,
        "public",
        "upsert must not touch public.t"
    );
    ensure_eq!(
        text(&h.lake, "SELECT v FROM marts.t WHERE id = 1").await?,
        "upsert",
        "upsert must write marts.t"
    );

    let returning = h
        .lake
        .query_one(
            "INSERT INTO marts.t VALUES (4, 'returned') RETURNING id, v",
            &[],
        )
        .await
        .context("INSERT ... RETURNING on marts.t")?;
    ensure_eq!(returning.get::<_, i32>(0), 4, "RETURNING id");
    ensure_eq!(returning.get::<_, String>(1), "returned", "RETURNING v");

    let mut sink = pin!(
        h.lake
            .copy_in("COPY marts.t (id, v) FROM STDIN")
            .await
            .context("start COPY into marts.t")?
    );
    sink.send(Bytes::from_static(b"3\tmarts-copy\n"))
        .await
        .context("send COPY row")?;
    let copied = sink.finish().await.context("finish COPY into marts.t")?;
    ensure_eq!(copied, 1, "COPY row count");
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM public.t").await?,
        1,
        "COPY must not write public.t"
    );
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.t").await?,
        4,
        "COPY must write marts.t"
    );

    command(h, "DELETE FROM marts.t WHERE id = 3").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM public.t").await?,
        1,
        "DELETE must not touch public.t"
    );
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.t").await?,
        3,
        "DELETE must remove only marts.t"
    );

    command(h, "TRUNCATE marts.t").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM public.t").await?,
        1,
        "TRUNCATE must not touch public.t"
    );
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.t").await?,
        0,
        "TRUNCATE must empty marts.t"
    );
    Ok(())
}

/// CTAS writes the schema it was created in, including the staged path inside
/// a transaction block, and leaves no target behind when the query fails.
async fn schema_qualified_ctas(h: &Harness) -> Result<()> {
    command(h, "CREATE TABLE public.c (id INT)").await?;
    command(h, "INSERT INTO public.c VALUES (1)").await?;
    command(h, "CREATE TABLE marts.c AS SELECT 2 AS id").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM public.c").await?,
        1,
        "CTAS must not append to public.c"
    );
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.c").await?,
        1,
        "CTAS must write marts.c"
    );

    command(h, "CREATE TABLE marts.c_no_public AS SELECT 3 AS id").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.c_no_public").await?,
        1,
        "CTAS without a public namesake must write marts"
    );

    let failed = h
        .lake
        .simple_query("CREATE TABLE marts.c_fail AS SELECT 1 / 0 AS id")
        .await;
    ensure!(failed.is_err(), "a failing CTAS query must fail");
    let tables = h
        .meta()
        .list_table_infos_by_schema(&h.lake_namespace, "marts")
        .await
        .context("list tables after failed CTAS")?;
    ensure!(
        !tables.iter().any(|table| table.table_name == "c_fail"),
        "a failed CTAS must leave no target metadata"
    );

    command(h, "BEGIN").await?;
    command(h, "CREATE TABLE marts.c_rollback AS SELECT 4 AS id").await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        h.meta()
            .get_table_info_by_schema_and_table_name(
                "c_rollback",
                &h.lake_namespace,
                "marts"
            )
            .await?
            .is_none(),
        "a rolled-back CTAS must leave no target metadata"
    );

    command(h, "BEGIN").await?;
    command(h, "CREATE TABLE marts.c_commit AS SELECT 5 AS id").await?;
    command(h, "COMMIT").await?;
    ensure_eq!(
        scalar(&h.lake, "SELECT count(*) FROM marts.c_commit").await?,
        1,
        "a committed CTAS must be readable"
    );
    Ok(())
}

/// Reads bind the provider the catalog resolved; a same-named table in
/// `public` must not satisfy a custom-schema column reference.
async fn schema_qualified_reads(h: &Harness) -> Result<()> {
    command(h, "CREATE TABLE public.read_t (id INT, pub_only TEXT)").await?;
    command(h, "CREATE TABLE marts.read_t (id INT, marts_only TEXT)").await?;
    command(h, "INSERT INTO public.read_t VALUES (1, 'public')").await?;
    command(h, "INSERT INTO marts.read_t VALUES (1, 'marts')").await?;

    ensure_eq!(
        text(&h.lake, "SELECT marts_only FROM marts.read_t").await?,
        "marts",
        "marts.read_t must resolve its own column"
    );
    ensure_eq!(
        text(&h.lake, "SELECT pub_only FROM public.read_t").await?,
        "public",
        "public.read_t must resolve its own column"
    );
    ensure!(
        h.lake
            .query("SELECT pub_only FROM marts.read_t", &[])
            .await
            .is_err(),
        "marts.read_t must not expose public.read_t's column"
    );
    ensure_eq!(
        scalar(
            &h.lake,
            "SELECT count(*) FROM marts.read_t m JOIN public.read_t p \
             ON m.id = p.id"
        )
        .await?,
        1,
        "same-named tables must join as distinct relations"
    );
    Ok(())
}

/// `ALTER TABLE ... SET SCHEMA`: moves a table or view between schemas,
/// keeps the physical table path, updates `table_name_id` at the public
/// boundary, refuses conflicts/missing targets, and participates in
/// transaction blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_set_schema_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(h, "CREATE SCHEMA set_a").await?;
            command(h, "CREATE SCHEMA set_b").await?;
            command(h, "CREATE SCHEMA set_c").await?;
            command(h, "CREATE SCHEMA set_src").await?;
            command(h, "CREATE SCHEMA set_dst").await?;
            command(
                h,
                "CREATE TABLE set_a.t (id BIGINT NOT NULL PRIMARY KEY, val TEXT)",
            )
            .await?;
            command(h, "INSERT INTO set_a.t VALUES (1, 'kept')").await?;
            let before = h
                .meta()
                .get_table_info_by_schema_and_table_name("t", &h.lake_namespace, "set_a")
                .await?
                .context("set_a.t metadata")?;

            command(h, "ALTER TABLE set_a.t SET SCHEMA set_b").await?;
            ensure_eq!(
                text(&h.lake, "SELECT val FROM set_b.t WHERE id = 1").await?,
                "kept",
                "the moved table keeps its rows"
            );
            expect_sqlstate(
                h,
                "SELECT count(*) FROM set_a.t",
                "42P01",
                "the old schema must no longer resolve the table",
            )
            .await?;
            let moved = h
                .meta()
                .get_table_info_by_schema_and_table_name("t", &h.lake_namespace, "set_b")
                .await?
                .context("set_b.t metadata")?;
            ensure_eq!(moved.pg_schema, "set_b", "metadata schema follows");
            ensure_eq!(
                moved.table_path,
                before.table_path,
                "SET SCHEMA must not move the physical data path"
            );

            // Crossing the public boundary updates table_name_id so the
            // other engines see (or stop seeing) the table.
            command(h, "ALTER TABLE set_b.t SET SCHEMA public").await?;
            ensure_eq!(
                text(&h.lake, "SELECT val FROM t WHERE id = 1").await?,
                "kept",
                "the table resolves in public"
            );
            let public_info = h
                .meta()
                .get_table_info_by_schema_and_table_name("t", &h.lake_namespace, "public")
                .await?
                .context("public t metadata")?;
            ensure_eq!(
                lakesoul_metadata::pg_schema_of(&public_info),
                "public",
                "public schema recorded"
            );
            command(h, "ALTER TABLE t SET SCHEMA set_b").await?;
            expect_sqlstate(h, "SELECT count(*) FROM t", "42P01", "public lost t")
                .await?;
            let pool = h.meta().pooled_client();
            let guard = pool.lock().await;
            let connection = guard.get(lakesoul_metadata::QueryType::RO).await?;
            let name_rows: i64 = connection
                .query_one(
                    "select count(*) from table_name_id \
                     where table_id = $1::TEXT and table_namespace = $2::TEXT",
                    &[&public_info.table_id, &h.lake_namespace],
                )
                .await?
                .get(0);
            ensure_eq!(
                name_rows,
                0,
                "a table moved out of public leaves table_name_id"
            );
            drop(connection);
            drop(guard);

            // Views move the same way, including one created in the block.
            command(h, "CREATE VIEW set_c.v AS SELECT 1 AS x").await?;
            command(h, "ALTER TABLE set_c.v SET SCHEMA set_b").await?;
            ensure_eq!(
                scalar(&h.lake, "SELECT x FROM set_b.v").await?,
                1,
                "the moved view resolves in its new schema"
            );
            expect_sqlstate(
                h,
                "SELECT x FROM set_c.v",
                "42P01",
                "the old schema lost the view",
            )
            .await?;
            command(h, "BEGIN").await?;
            command(h, "CREATE VIEW set_c.v2 AS SELECT 2 AS y").await?;
            command(h, "ALTER TABLE set_c.v2 SET SCHEMA set_b").await?;
            ensure_eq!(
                scalar(&h.lake, "SELECT y FROM set_b.v2").await?,
                2,
                "a view created and moved in one block is visible in-block"
            );
            command(h, "COMMIT").await?;
            ensure_eq!(
                scalar(&h.lake, "SELECT y FROM set_b.v2").await?,
                2,
                "the view created and moved in a block survives COMMIT"
            );
            expect_sqlstate(
                h,
                "SELECT y FROM set_c.v2",
                "42P01",
                "the created view did not stay in its old schema",
            )
            .await?;

            // Name conflicts and missing objects.
            command(h, "CREATE TABLE set_a.src (id INT)").await?;
            command(h, "INSERT INTO set_a.src VALUES (1)").await?;
            command(h, "CREATE TABLE set_b.src (id INT)").await?;
            expect_sqlstate(
                h,
                "ALTER TABLE set_a.src SET SCHEMA set_b",
                "42P07",
                "a relation with the target name must refuse the move",
            )
            .await?;
            ensure_eq!(
                scalar(&h.lake, "SELECT count(*) FROM set_a.src").await?,
                1,
                "the refused move leaves the source table in place"
            );
            expect_sqlstate(
                h,
                "ALTER TABLE set_a.src SET SCHEMA no_such_schema",
                "3F000",
                "the target schema must exist",
            )
            .await?;
            expect_sqlstate(
                h,
                "ALTER TABLE no_such_rel SET SCHEMA set_b",
                "42P01",
                "a missing relation is 42P01",
            )
            .await?;
            command(h, "ALTER TABLE IF EXISTS no_such_rel SET SCHEMA set_b").await?;

            // Transaction blocks: invisible to peers until COMMIT, ROLLBACK
            // restores the original location, and a committed move can empty
            // its source schema for DROP SCHEMA in the same block.
            let peer = h.connect_lake().await?;
            command(h, "BEGIN").await?;
            command(h, "ALTER TABLE set_b.t SET SCHEMA set_a").await?;
            ensure_eq!(
                text(&h.lake, "SELECT val FROM set_a.t WHERE id = 1").await?,
                "kept",
                "the block sees its staged move"
            );
            ensure_eq!(
                scalar(&peer, "SELECT count(*) FROM set_b.t").await?,
                1,
                "a peer keeps seeing the old location before COMMIT"
            );
            command(h, "ROLLBACK").await?;
            ensure_eq!(
                text(&h.lake, "SELECT val FROM set_b.t WHERE id = 1").await?,
                "kept",
                "ROLLBACK restores the old location"
            );
            expect_sqlstate(
                h,
                "SELECT count(*) FROM set_a.t",
                "42P01",
                "ROLLBACK removes the staged location",
            )
            .await?;

            command(h, "CREATE TABLE set_src.x (id BIGINT NOT NULL PRIMARY KEY)").await?;
            command(h, "INSERT INTO set_src.x VALUES (7)").await?;
            command(h, "BEGIN").await?;
            command(h, "ALTER TABLE set_src.x SET SCHEMA set_dst").await?;
            command(h, "DROP SCHEMA set_src").await?;
            command(h, "COMMIT").await?;
            ensure_eq!(
                scalar(&h.lake, "SELECT count(*) FROM set_dst.x").await?,
                1,
                "the table moved out before its source schema was dropped"
            );
            ensure_eq!(
                scalar(
                    &h.lake,
                    "SELECT count(*) FROM pg_namespace WHERE nspname = 'set_src'"
                )
                .await?,
                0,
                "the emptied source schema was dropped"
            );
            Ok(())
        })
    })
    .await
}

async fn command(h: &Harness, sql: &str) -> Result<()> {
    command_client(&h.lake, sql).await
}

async fn command_client(client: &tokio_postgres::Client, sql: &str) -> Result<()> {
    client
        .simple_query(sql)
        .await
        .with_context(|| format!("SQL={sql} expected success"))?;
    Ok(())
}

async fn expect_sqlstate(
    h: &Harness,
    sql: &str,
    expected: &str,
    context: &str,
) -> Result<()> {
    let error = h.lake.simple_query(sql).await.expect_err(context);
    let actual = error
        .code()
        .map(tokio_postgres::error::SqlState::code)
        .unwrap_or("<none>");
    ensure_eq!(actual, expected, "{context}: SQL={sql}");
    Ok(())
}

async fn scalar(client: &tokio_postgres::Client, sql: &str) -> Result<i64> {
    let row = client
        .query_one(sql, &[])
        .await
        .with_context(|| format!("SQL={sql}"))?;
    row.try_get(0).with_context(|| format!("SQL={sql}"))
}

async fn text(client: &tokio_postgres::Client, sql: &str) -> Result<String> {
    let row = client
        .query_one(sql, &[])
        .await
        .with_context(|| format!("SQL={sql}"))?;
    row.try_get(0).with_context(|| format!("SQL={sql}"))
}

/// `DROP SCHEMA ... CASCADE` drops tables, views and the schema atomically,
/// and a rollback restores all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_drop_cascade_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let schema = format!("cascade_{}", uuid::Uuid::new_v4().simple());
            command(h, &format!("CREATE SCHEMA {schema}")).await?;
            command(h, &format!("CREATE TABLE {schema}.t (id INT PRIMARY KEY)")).await?;
            command(
                h,
                &format!("CREATE VIEW {schema}.v AS SELECT * FROM {schema}.t"),
            )
            .await?;
            command(h, &format!("INSERT INTO {schema}.t VALUES (1)")).await?;

            command(h, "BEGIN").await?;
            command(h, &format!("DROP SCHEMA {schema} CASCADE")).await?;
            expect_sqlstate(
                h,
                &format!("SELECT * FROM {schema}.t"),
                "42P01",
                "the dropped table must be gone inside the block",
            )
            .await?;
            command(h, "ROLLBACK").await?;
            ensure_eq!(
                scalar(&h.lake, &format!("SELECT count(*) FROM {schema}.t")).await?,
                1,
                "ROLLBACK must restore the cascaded table and its rows"
            );

            command(h, &format!("DROP SCHEMA {schema} CASCADE")).await?;
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace WHERE nspname = '{schema}'"
                    )
                )
                .await?,
                0,
                "the cascaded schema must be gone"
            );
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM information_schema.tables \
                         WHERE table_schema = '{schema}'"
                    )
                )
                .await?,
                0,
                "the cascaded tables must be gone"
            );
            expect_sqlstate(
                h,
                "DROP SCHEMA public CASCADE",
                "0A000",
                "public cannot be dropped",
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// Schema comments are stored in `pg.schemas`, exposed through
/// `pg_description`/`obj_description`, and follow transaction blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_comment_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let schema = format!("comment_{}", uuid::Uuid::new_v4().simple());
            command(h, &format!("CREATE SCHEMA {schema}")).await?;
            command(h, &format!("COMMENT ON SCHEMA {schema} IS 'first'")).await?;
            ensure_eq!(
                text(
                    &h.lake,
                    &format!(
                        "SELECT obj_description(n.oid, 'pg_namespace') \
                         FROM pg_namespace n WHERE n.nspname = '{schema}'"
                    )
                )
                .await?,
                "first",
                "obj_description must report the schema comment"
            );
            ensure_eq!(
                text(
                    &h.lake,
                    &format!(
                        "SELECT description FROM pg_description d \
                         JOIN pg_namespace n ON n.oid = d.objoid \
                         WHERE n.nspname = '{schema}'"
                    )
                )
                .await?,
                "first",
                "pg_description must expose the schema comment"
            );

            command(h, "BEGIN").await?;
            command(h, &format!("COMMENT ON SCHEMA {schema} IS 'in block'")).await?;
            ensure_eq!(
                text(
                    &h.lake,
                    &format!(
                        "SELECT obj_description(n.oid, 'pg_namespace') \
                         FROM pg_namespace n WHERE n.nspname = '{schema}'"
                    )
                )
                .await?,
                "in block",
                "the block must see its staged comment"
            );
            command(h, "ROLLBACK").await?;
            ensure_eq!(
                text(
                    &h.lake,
                    &format!(
                        "SELECT obj_description(n.oid, 'pg_namespace') \
                         FROM pg_namespace n WHERE n.nspname = '{schema}'"
                    )
                )
                .await?,
                "first",
                "ROLLBACK must restore the previous comment"
            );

            command(h, &format!("COMMENT ON SCHEMA {schema} IS NULL")).await?;
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace n \
                         WHERE n.nspname = '{schema}' \
                           AND obj_description(n.oid, 'pg_namespace') IS NULL"
                    )
                )
                .await?,
                1,
                "COMMENT ... IS NULL must clear the comment"
            );
            command(h, "COMMENT ON SCHEMA public IS 'shared'").await?;
            ensure_eq!(
                text(
                    &h.lake,
                    "SELECT obj_description(n.oid, 'pg_namespace') \
                     FROM pg_namespace n WHERE n.nspname = 'public'"
                )
                .await?,
                "shared",
                "the public schema comment maps to the namespace comment"
            );
            command(h, "COMMENT ON SCHEMA public IS NULL").await?;
            command(h, &format!("DROP SCHEMA {schema}")).await?;
            Ok(())
        })
    })
    .await
}

/// `CREATE SCHEMA ... AUTHORIZATION`, `ALTER SCHEMA ... OWNER TO` and
/// `ALTER SCHEMA ... RENAME TO` update the registry and move the relations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_alter_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let user = text(&h.lake, "SELECT current_user").await?;
            let schema = format!("alter_{}", uuid::Uuid::new_v4().simple());
            let renamed = format!("{schema}_renamed");
            command(h, &format!("CREATE SCHEMA {schema} AUTHORIZATION {user}")).await?;
            let info = h
                .meta()
                .list_pg_schema_infos(&h.lake_namespace)
                .await?
                .into_iter()
                .find(|info| info.schema == schema)
                .expect("created schema must be registered");
            ensure_eq!(info.creator, user, "AUTHORIZATION must set the owner");

            command(h, &format!("ALTER SCHEMA {schema} OWNER TO {user}")).await?;
            command(h, &format!("ALTER SCHEMA {schema} RENAME TO {renamed}")).await?;
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace WHERE nspname = '{schema}'"
                    )
                )
                .await?,
                0,
                "the old schema name must disappear"
            );
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace WHERE nspname = '{renamed}'"
                    )
                )
                .await?,
                1,
                "the new schema name must appear"
            );

            command(h, &format!("CREATE TABLE {renamed}.t (id INT PRIMARY KEY)")).await?;
            command(h, &format!("INSERT INTO {renamed}.t VALUES (7)")).await?;
            command(
                h,
                &format!("CREATE VIEW {renamed}.v AS SELECT * FROM {renamed}.t"),
            )
            .await?;
            command(h, &format!("COMMENT ON SCHEMA {renamed} IS 'kept'")).await?;
            command(h, "BEGIN").await?;
            let third = format!("{schema}_third");
            command(h, &format!("ALTER SCHEMA {renamed} RENAME TO {third}")).await?;
            ensure_eq!(
                scalar(&h.lake, &format!("SELECT count(*) FROM {third}.t")).await?,
                1,
                "a renamed schema must resolve its tables inside the block"
            );
            command(h, &format!("INSERT INTO {third}.t VALUES (8)")).await?;
            command(h, "ROLLBACK").await?;
            ensure_eq!(
                scalar(&h.lake, &format!("SELECT count(*) FROM {renamed}.t")).await?,
                1,
                "ROLLBACK must restore the schema name, table and rows"
            );
            expect_sqlstate(
                h,
                &format!("SELECT * FROM {third}.t"),
                "42P01",
                "the rolled-back name must not resolve",
            )
            .await?;
            ensure_eq!(
                text(
                    &h.lake,
                    &format!(
                        "SELECT obj_description(n.oid, 'pg_namespace') \
                         FROM pg_namespace n WHERE n.nspname = '{renamed}'"
                    )
                )
                .await?,
                "kept",
                "a rename must keep the schema comment"
            );

            expect_sqlstate(
                h,
                "ALTER SCHEMA public RENAME TO public_x",
                "0A000",
                "public cannot be renamed",
            )
            .await?;
            expect_sqlstate(
                h,
                &format!("ALTER SCHEMA {schema}_missing RENAME TO x"),
                "3F000",
                "a missing schema must be reported",
            )
            .await?;

            command(h, &format!("DROP SCHEMA {renamed} CASCADE")).await?;
            Ok(())
        })
    })
    .await
}

/// A block can reuse a schema name after renaming the old schema away; the
/// metadata transaction must order the renames without a collision.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_rename_swap_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let first = format!("swap_a_{}", uuid::Uuid::new_v4().simple());
            let second = format!("swap_b_{}", uuid::Uuid::new_v4().simple());
            let temporary = format!("swap_tmp_{}", uuid::Uuid::new_v4().simple());
            command(h, &format!("CREATE SCHEMA {first}")).await?;
            command(h, &format!("CREATE SCHEMA {second}")).await?;
            command(h, &format!("CREATE TABLE {first}.t (id INT)")).await?;
            command(h, &format!("INSERT INTO {first}.t VALUES (1)")).await?;

            command(h, "BEGIN").await?;
            command(h, &format!("ALTER SCHEMA {first} RENAME TO {temporary}")).await?;
            command(h, &format!("ALTER SCHEMA {second} RENAME TO {first}")).await?;
            command(h, &format!("ALTER SCHEMA {temporary} RENAME TO {second}")).await?;
            command(h, "COMMIT").await?;

            ensure_eq!(
                scalar(&h.lake, &format!("SELECT count(*) FROM {second}.t")).await?,
                1,
                "the swapped schema must keep its table and rows"
            );
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace \
                         WHERE nspname IN ('{first}', '{second}', '{temporary}')"
                    )
                )
                .await?,
                2,
                "the temporary rename name must not remain"
            );
            command(h, &format!("DROP SCHEMA {first} CASCADE")).await?;
            command(h, &format!("DROP SCHEMA {second} CASCADE")).await?;
            Ok(())
        })
    })
    .await
}

/// Invalid schema names are refused instead of falling through to the
/// generic read-only error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_ddl_validation() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let schema = format!("ddl_refuse_{}", uuid::Uuid::new_v4().simple());
            command(h, &format!("CREATE SCHEMA {schema}")).await?;
            command(h, &format!("CREATE TABLE {schema}.t (id INT)")).await?;

            command(h, &format!("SET SCHEMA '{schema}'")).await?;
            ensure_eq!(
                text(&h.lake, "SHOW search_path").await?,
                schema,
                "SET SCHEMA must set a custom search path"
            );
            ensure_eq!(
                text(&h.lake, "SELECT current_schema()").await?,
                schema,
                "current_schema must follow SET SCHEMA"
            );
            command(h, &format!("SET search_path = '{schema}, public'")).await?;
            ensure_eq!(
                text(&h.lake, "SHOW search_path").await?,
                format!("{schema}, public"),
                "a custom search path must be accepted"
            );
            command(h, "SET SCHEMA 'public'").await?;
            command(h, "SET search_path = 'public, pg_catalog'").await?;

            expect_sqlstate(
                h,
                "CREATE TABLE public.\"a.b\" (id INT)",
                "0A000",
                "a dot in a relation name must be refused",
            )
            .await?;
            expect_sqlstate(
                h,
                "CREATE SCHEMA \"a.b\"",
                "0A000",
                "a dot in a schema name must be refused",
            )
            .await?;
            expect_sqlstate(
                h,
                "CREATE SCHEMA pg_user_schema",
                "3F000",
                "the pg_ schema prefix is reserved",
            )
            .await?;
            ensure_eq!(
                scalar(
                    &h.lake,
                    &format!(
                        "SELECT count(*) FROM pg_namespace WHERE nspname = '{schema}'"
                    )
                )
                .await?,
                1,
                "a refused schema DDL must leave the schema in place"
            );

            command(h, &format!("DROP TABLE {schema}.t")).await?;
            command(h, &format!("DROP SCHEMA {schema}")).await?;
            Ok(())
        })
    })
    .await
}

/// psql's `\dn+` probes namespace comments through `obj_description`.
/// An OID that names no schema answers NULL instead of failing the whole
/// catalog query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_comment_probe_is_null() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let row = h
                .lake
                .query_one("SELECT obj_description(1, 'pg_namespace') IS NULL", &[])
                .await?;
            ensure!(
                row.get::<_, bool>(0),
                "obj_description must return NULL for a namespace without a comment"
            );
            // The exact psql `\dn+` catalog probe must plan and run.
            let rows = h
                .lake
                .query(
                    "SELECT n.nspname, pg_catalog.pg_get_userbyid(n.nspowner), \
                            pg_catalog.array_to_string(n.nspacl, E'\\n'), \
                            pg_catalog.obj_description(n.oid, 'pg_namespace') \
                     FROM pg_catalog.pg_namespace n \
                     WHERE n.nspname !~ '^pg_' \
                       AND n.nspname <> 'information_schema' \
                     ORDER BY 1",
                    &[],
                )
                .await?;
            ensure!(
                rows.iter().any(|row| row.get::<_, String>(0) == "public"),
                "psql \\dn+ query must list public"
            );
            Ok(())
        })
    })
    .await
}
