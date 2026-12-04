// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL view contracts for the dbt adapter.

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

async fn views(h: &Harness) -> Result<()> {
    command(
        h,
        "CREATE VIEW view_items AS \
         SELECT id, label FROM items WHERE id = 1",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_items").await? == 2,
        "view must return the base rows"
    );
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'public' AND c.relname = 'view_items' \
               AND c.relkind = 'v'",
        )
        .await?
            == 1,
        "view must be listed as relkind v"
    );
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'view_items' AND a.attnum > 0",
        )
        .await?
            == 2,
        "view columns must be visible to pg_attribute"
    );

    command(
        h,
        "CREATE OR REPLACE VIEW view_items AS \
         SELECT id, label FROM items WHERE id = 2",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_items").await? == 1,
        "replaced view must return the new projection"
    );
    command(
        h,
        "ALTER VIEW view_items AS SELECT id, label FROM items WHERE id >= 2",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_items").await? == 1,
        "ALTER VIEW must replace the definition"
    );
    ensure!(
        error_code(h, "ALTER VIEW view_items AS SELECT label, id FROM items").await?
            == "42P16",
        "ALTER VIEW must keep the output column names and types"
    );
    command(h, "ALTER TABLE view_items RENAME TO view_items_renamed").await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_items_renamed").await? == 1,
        "renamed view must stay queryable"
    );
    ensure!(
        error_code(h, "SELECT * FROM view_items").await? == "42P01",
        "old view name must be gone after RENAME"
    );

    command(
        h,
        "CREATE VIEW view_over_view AS SELECT id FROM view_items_renamed",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_over_view").await? == 1,
        "view over view must resolve"
    );

    command(
        h,
        "CREATE VIEW view_alias (renamed_id) AS SELECT id FROM items WHERE id = 1",
    )
    .await?;
    ensure!(
        scalar(h, "SELECT count(*) FROM view_alias WHERE renamed_id = 1").await? == 2,
        "view column aliases must be applied"
    );

    // A view name and a table name share one namespace.
    ensure!(
        error_code(h, "CREATE VIEW items AS SELECT 1").await? == "42P07",
        "CREATE VIEW over an existing table must fail"
    );
    ensure!(
        error_code(h, "CREATE TABLE view_items_renamed (id INT)").await? == "42P07",
        "CREATE TABLE over an existing view must fail"
    );
    ensure!(
        error_code(h, "DROP TABLE view_items_renamed").await? == "42809",
        "DROP TABLE on a view must report wrong object type"
    );
    ensure!(
        error_code(h, "DROP VIEW items").await? == "42809",
        "DROP VIEW on a table must report wrong object type"
    );

    // A view created in a block is published only by COMMIT.
    command(h, "BEGIN").await?;
    command(h, "CREATE VIEW view_rollback AS SELECT 1 AS id").await?;
    command(h, "ROLLBACK").await?;
    ensure!(
        error_code(h, "SELECT * FROM view_rollback").await? == "42P01",
        "rolled-back view must not leave metadata"
    );

    // The dbt view materialization shape: create a temporary view, rename
    // the existing target aside, rename the temporary view into place and
    // drop the backup, all in one transaction block.
    command(h, "CREATE VIEW view_swap AS SELECT 1 AS id").await?;
    command(h, "BEGIN").await?;
    command(h, "CREATE VIEW view_swap_tmp AS SELECT 2 AS id").await?;
    command(h, "ALTER TABLE view_swap RENAME TO view_swap_backup").await?;
    command(h, "ALTER TABLE view_swap_tmp RENAME TO view_swap").await?;
    command(h, "DROP VIEW view_swap_backup").await?;
    command(h, "COMMIT").await?;
    ensure!(
        scalar(h, "SELECT id FROM view_swap").await? == 2,
        "transactional view swap must publish the intermediate definition"
    );
    command(h, "DROP VIEW view_swap").await?;

    // The extended protocol claims CREATE VIEW at Parse and executes it.
    let prepared = h
        .lake
        .prepare("CREATE VIEW view_extended AS SELECT 1 AS id")
        .await
        .context("extended Parse of CREATE VIEW")?;
    h.lake
        .execute(&prepared, &[])
        .await
        .context("extended Execute of CREATE VIEW")?;
    ensure!(
        scalar(h, "SELECT id FROM view_extended").await? == 1,
        "extended CREATE VIEW must be queryable"
    );

    ensure!(
        error_code(h, "CREATE MATERIALIZED VIEW view_mat AS SELECT 1").await? == "0A000",
        "materialized views must stay unsupported"
    );

    command(h, "DROP VIEW view_over_view").await?;
    command(h, "DROP VIEW view_alias").await?;
    command(h, "DROP VIEW view_extended").await?;
    command(h, "DROP VIEW view_items_renamed").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_lifecycle() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { views(h).await })).await
}

/// `information_schema.views` uses PostgreSQL's `view_definition` column (the
/// DataFusion stock table calls it `definition`) and exposes the standard
/// read-only updatability fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn information_schema_views_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(h, "CREATE VIEW info_schema_view AS SELECT 1 AS id").await?;
            let row = h
                .lake
                .query_one(
                    "SELECT table_schema, table_name, view_definition, \
                            is_updatable, is_insertable_into \
                     FROM information_schema.views \
                     WHERE table_name = 'info_schema_view'",
                    &[],
                )
                .await?;
            ensure!(row.get::<_, String>(0) == "public");
            ensure!(row.get::<_, String>(1) == "info_schema_view");
            ensure!(
                row.get::<_, String>(2)
                    .to_ascii_lowercase()
                    .contains("select"),
                "view_definition must carry the view SQL"
            );
            ensure!(row.get::<_, String>(3) == "NO");
            ensure!(row.get::<_, String>(4) == "NO");
            command(h, "DROP VIEW info_schema_view").await?;
            Ok(())
        })
    })
    .await
}
