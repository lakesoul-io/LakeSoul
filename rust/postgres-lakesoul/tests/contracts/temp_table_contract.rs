// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `CREATE TABLE AS` and session-local temporary-table contracts.
//!
//! The temp cases prove the PostgreSQL lifecycle the dbt adapter relies on:
//! CTAS creates a readable table, temp tables live in `pg_temp`, an
//! unqualified name shadows `public`, and DROP/transaction end removes them.
//! The permanent CTAS cases prove the metadata table is published and the
//! rows are inserted through the ordinary LakeSoul write path.

use anyhow::{Context, Result, bail, ensure};

use crate::support::{self, Harness};

async fn command(h: &Harness, sql: &str) -> Result<()> {
    h.lake
        .batch_execute(sql)
        .await
        .with_context(|| format!("execute {sql}"))
}

async fn scalar(h: &Harness, sql: &str) -> Result<i64> {
    let row = h
        .lake
        .query_one(sql, &[])
        .await
        .with_context(|| format!("query {sql}"))?;
    Ok(row.get(0))
}

async fn error_code(h: &Harness, sql: &str) -> Result<String> {
    match h.lake.simple_query(sql).await {
        Ok(_) => bail!("expected {sql} to fail"),
        Err(error) => {
            let db = error
                .as_db_error()
                .with_context(|| format!("expected a server error for {sql}"))?;
            Ok(db.code().code().to_string())
        }
    }
}

async fn overview(h: &Harness) -> Result<()> {
    // Permanent CTAS: the table is a normal LakeSoul table and the rows come
    // from the ordinary INSERT ... SELECT path.
    command(
        h,
        "CREATE TABLE ctas_items AS \
         SELECT id, val, label FROM items WHERE id <= 2",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM ctas_items").await? == 3,
        "CTAS must copy the selected rows"
    );
    ensure!(
        h.meta()
            .get_table_info_by_table_name("ctas_items", &h.lake_namespace)
            .await?
            .is_some(),
        "CTAS must publish a LakeSoul table"
    );
    command(h, "DROP TABLE ctas_items").await?;

    // The extended protocol must claim CTAS at Parse and execute it.
    let extended = h
        .lake
        .prepare("CREATE TABLE ctas_extended AS SELECT id FROM items WHERE id = 1")
        .await
        .context("extended Parse of CTAS")?;
    h.lake
        .execute(&extended, &[])
        .await
        .context("extended Execute of CTAS")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM ctas_extended").await? == 2,
        "extended CTAS must insert the selected rows"
    );
    command(h, "DROP TABLE ctas_extended").await?;

    // A CTAS inside a block is published only by COMMIT.
    command(h, "BEGIN").await?;
    command(
        h,
        "CREATE TABLE ctas_tx AS SELECT id FROM items WHERE id = 1",
    )
    .await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        error_code(h, "SELECT * FROM ctas_tx").await? == "42P01",
        "rolled-back CTAS must not leave a table"
    );
    command(h, "BEGIN").await?;
    command(
        h,
        "CREATE TABLE ctas_tx AS SELECT id FROM items WHERE id = 1",
    )
    .await?;
    command(h, "COMMIT").await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM ctas_tx").await? == 2,
        "committed CTAS must be visible"
    );
    command(h, "DROP TABLE ctas_tx").await?;

    // dbt snapshots create their target with `WITH (primary_key = ...)`:
    // the option names the key column, which becomes a stored primary key.
    command(
        h,
        "CREATE TABLE ctas_snapshot \
         WITH (primary_key = 'dbt_scd_id') AS \
         SELECT i AS id, CAST(i AS TEXT) AS dbt_scd_id, \
                CAST(NULL AS TEXT) AS dbt_valid_to \
         FROM generate_series(1, 3) AS t(i)",
    )
    .await?;
    ensure!(
        error_code(
            h,
            "INSERT INTO ctas_snapshot (id, dbt_scd_id) VALUES (9, NULL)",
        )
        .await?
            == "23502",
        "the primary_key option must make the key column non-nullable"
    );
    command(
        h,
        "UPDATE ctas_snapshot SET dbt_valid_to = '2024-01-02' WHERE id = 1",
    )
    .await?;
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM ctas_snapshot WHERE dbt_valid_to IS NOT NULL",
        )
        .await?
            == 1,
        "a table created with primary_key must accept an UPDATE"
    );
    command(h, "DROP TABLE ctas_snapshot").await?;
    ensure!(
        error_code(
            h,
            "CREATE TABLE ctas_unknown_key \
             WITH (primary_key = 'nope') AS SELECT 1 AS id",
        )
        .await?
            == "42703",
        "primary_key must name a CTAS output column"
    );
    ensure!(
        error_code(
            h,
            "CREATE TABLE ctas_two_keys \
             WITH (primary_key = 'id, other') AS SELECT 1 AS id, 2 AS other",
        )
        .await?
            == "22023",
        "primary_key accepts exactly one column"
    );

    // Temp CTAS: data is read from the session's Parquet directory, the
    // relation is listed under pg_temp, and DROP removes it.
    command(
        h,
        "CREATE TEMP TABLE tmp_items AS SELECT id, val, label FROM items",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM tmp_items").await? == 4,
        "temp CTAS must expose the query result"
    );
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'pg_temp' AND c.relname = 'tmp_items'",
        )
        .await?
            == 1,
        "temp table must appear in pg_temp"
    );
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'pg_temp' AND c.relname = 'tmp_items' \
               AND a.attnum > 0",
        )
        .await?
            == 3,
        "temp table columns must be visible to pg_attribute"
    );
    command(h, "DROP TABLE tmp_items").await?;
    ensure!(
        error_code(h, "SELECT * FROM tmp_items").await? == "42P01",
        "dropped temp table must be gone"
    );

    command(
        h,
        "CREATE TEMP TABLE tmp_empty AS SELECT * FROM empty_items",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM tmp_empty").await? == 0,
        "empty temp CTAS must keep the schema and return no rows"
    );
    command(h, "DROP TABLE tmp_empty").await?;

    // An unqualified temp name shadows a permanent table; dropping the temp
    // relation reveals the permanent one again.
    command(h, "CREATE TABLE shadowed (id INT)").await?;
    command(h, "INSERT INTO shadowed VALUES (1), (2)").await?;
    command(h, "CREATE TEMP TABLE shadowed AS SELECT 99 AS id").await?;
    ensure!(
        scalar(h, "SELECT id FROM shadowed").await? == 99,
        "temp table must shadow the public table"
    );
    command(h, "DROP TABLE shadowed").await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM shadowed").await? == 2,
        "dropping the temp table must reveal the public table"
    );
    command(h, "DROP TABLE shadowed").await?;

    // A declared-schema temp table is empty until data is supplied. INSERT is
    // deliberately outside this phase, but SELECT and DROP must work.
    command(h, "CREATE TEMP TABLE tmp_declared (id INT, name TEXT)").await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM tmp_declared").await? == 0,
        "declared temp table must start empty"
    );
    ensure!(
        error_code(h, "INSERT INTO tmp_declared VALUES (1, 'x')").await? == "0A000",
        "INSERT into a temp table is outside this phase"
    );
    command(h, "DROP TABLE tmp_declared").await?;

    // A temp table created in a block is removed by ROLLBACK.
    command(h, "BEGIN").await?;
    command(h, "CREATE TEMP TABLE tmp_rollback AS SELECT 1 AS id").await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        error_code(h, "SELECT * FROM tmp_rollback").await? == "42P01",
        "rolled-back temp table must be gone"
    );

    // CREATE followed by DROP in one block: ROLLBACK restores neither.
    command(h, "BEGIN").await?;
    command(h, "CREATE TEMP TABLE tmp_pair AS SELECT 1 AS id").await?;
    command(h, "DROP TABLE tmp_pair").await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        error_code(h, "SELECT * FROM tmp_pair").await? == "42P01",
        "a create+drop pair must not be resurrected by ROLLBACK"
    );

    // DROP of an existing temp table in a block: ROLLBACK restores it.
    command(h, "CREATE TEMP TABLE tmp_restore AS SELECT 1 AS id").await?;
    command(h, "BEGIN").await?;
    command(h, "DROP TABLE tmp_restore").await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM tmp_restore").await? == 1,
        "ROLLBACK must restore a temp table dropped in the block"
    );
    command(h, "DROP TABLE tmp_restore").await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctas_and_temp_tables() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { overview(h).await })).await
}
