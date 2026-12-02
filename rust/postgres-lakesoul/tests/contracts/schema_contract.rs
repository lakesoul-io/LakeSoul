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
