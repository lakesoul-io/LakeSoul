// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Table and column comments through the PostgreSQL wire endpoint.
//!
//! Column comments live in the Arrow field metadata (`spark_comment`) and
//! table comments in `table_info.properties["comment"]`. These cases cover
//! the PG read/write surface: `COMMENT ON`, psql's `col_description` and
//! `obj_description` queries, schema isolation, type changes and transaction
//! staging.

use anyhow::{Context, Result, bail, ensure};

use crate::support::{self, Harness};

async fn command(h: &Harness, sql: &str) -> Result<()> {
    h.lake
        .batch_execute(sql)
        .await
        .with_context(|| format!("execute {sql}"))
}

async fn text(h: &Harness, sql: &str) -> Result<Option<String>> {
    let row = h
        .lake
        .query_one(sql, &[])
        .await
        .with_context(|| format!("query {sql}"))?;
    Ok(row.get(0))
}

async fn table_comment(h: &Harness, schema: &str, table: &str) -> Result<Option<String>> {
    text(
        h,
        &format!(
            "SELECT obj_description(c.oid, 'pg_class') \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{schema}' AND c.relname = '{table}'"
        ),
    )
    .await
}

async fn column_comment(
    h: &Harness,
    schema: &str,
    table: &str,
    column: &str,
) -> Result<Option<String>> {
    text(
        h,
        &format!(
            "SELECT col_description(a.attrelid, a.attnum) \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{schema}' AND c.relname = '{table}' \
               AND a.attname = '{column}'"
        ),
    )
    .await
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn comment_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(h, "CREATE SCHEMA comment_schema").await?;
            command(
                h,
                "CREATE TABLE comment_schema.t (\
                   id BIGINT PRIMARY KEY, \
                   body VARCHAR(100) COMMENT 'body comment'\
                 ) COMMENT 'table comment'",
            )
            .await?;

            ensure!(
                table_comment(h, "comment_schema", "t").await?
                    == Some("table comment".to_string()),
                "CREATE TABLE COMMENT must be visible through obj_description"
            );
            ensure!(
                column_comment(h, "comment_schema", "t", "body").await?
                    == Some("body comment".to_string()),
                "column COMMENT must be visible through col_description"
            );

            command(
                h,
                "COMMENT ON TABLE comment_schema.t IS 'updated table comment'",
            )
            .await?;
            command(
                h,
                "COMMENT ON COLUMN comment_schema.t.body IS 'updated body comment'",
            )
            .await?;
            ensure!(
                table_comment(h, "comment_schema", "t").await?
                    == Some("updated table comment".to_string())
            );
            ensure!(
                column_comment(h, "comment_schema", "t", "body").await?
                    == Some("updated body comment".to_string())
            );

            command(
                h,
                "ALTER TABLE comment_schema.t ADD COLUMN extra TEXT COMMENT 'extra comment'",
            )
            .await?;
            ensure!(
                column_comment(h, "comment_schema", "t", "extra").await?
                    == Some("extra comment".to_string()),
                "ADD COLUMN COMMENT must store spark_comment"
            );

            // A type change keeps the field's comment metadata.
            command(
                h,
                "ALTER TABLE comment_schema.t ALTER COLUMN body TYPE VARCHAR(200)",
            )
            .await?;
            ensure!(
                column_comment(h, "comment_schema", "t", "body").await?
                    == Some("updated body comment".to_string()),
                "ALTER COLUMN TYPE must preserve spark_comment"
            );

            ensure!(
                text(
                    h,
                    "SELECT description FROM pg_description d \
                     JOIN pg_class c ON c.oid = d.objoid \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'comment_schema' AND c.relname = 't' \
                       AND d.objsubid = 0 \
                       AND d.classoid = 'pg_catalog.pg_class'::regclass"
                )
                .await?
                    == Some("updated table comment".to_string()),
                "pg_description lists table comments"
            );
            ensure!(
                text(
                    h,
                    "SELECT description FROM pg_description \
                     WHERE classoid = 'pg_class'::regclass AND objsubid = 0"
                )
                .await?
                    == Some("updated table comment".to_string()),
                "unqualified pg_class classoid must match pg_description rows"
            );
            ensure!(
                text(
                    h,
                    "SELECT obj_description('comment_schema.t'::regclass, 'pg_class')"
                )
                .await?
                    == Some("updated table comment".to_string()),
                "direct obj_description must use pg_description"
            );
            ensure!(
                text(
                    h,
                    "SELECT col_description('comment_schema.t'::regclass, 2)"
                )
                .await?
                    == Some("updated body comment".to_string()),
                "direct col_description must use pg_description"
            );
            ensure!(
                text(
                    h,
                    "SELECT pg_catalog.col_description(c.oid, a.attnum) \
                     FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON a.attrelid = c.oid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'comment_schema' AND c.relname = 't' \
                       AND a.attname = 'body'"
                )
                .await?
                    == Some("updated body comment".to_string()),
                "correlated col_description must be aggregated"
            );
            ensure!(
                text(
                    h,
                    "SELECT pg_catalog.col_description(cls.oid, attr.attnum) \
                     FROM pg_catalog.pg_attribute AS attr \
                     INNER JOIN pg_catalog.pg_class AS cls ON attr.attrelid = cls.oid \
                     INNER JOIN pg_catalog.pg_namespace AS nsp \
                       ON nsp.oid = cls.relnamespace \
                     INNER JOIN pg_catalog.pg_type AS typ ON attr.atttypid = typ.oid \
                     WHERE attr.attnum > 0 AND NOT attr.attisdropped \
                       AND nsp.nspname LIKE 'comment_schema' \
                       AND cls.relname LIKE 't' AND attr.attname = 'body'"
                )
                .await?
                    == Some("updated body comment".to_string()),
                "ADBC col_description shape must plan"
            );
            command(
                h,
                "COMMENT ON COLUMN comment_schema.t.body IS NULL",
            )
            .await?;
            ensure!(
                column_comment(h, "comment_schema", "t", "body").await?.is_none(),
                "COMMENT ... IS NULL removes the column comment"
            );
            command(h, "COMMENT ON COLUMN comment_schema.t.body IS ''").await?;
            ensure!(
                column_comment(h, "comment_schema", "t", "body").await?
                    == Some(String::new()),
                "COMMENT ... IS '' keeps an empty comment"
            );

            // Same table name in public and a custom schema must not share
            // comments.
            command(
                h,
                "CREATE TABLE public.comment_same (id INT) COMMENT 'public comment'",
            )
            .await?;
            command(
                h,
                "CREATE TABLE comment_schema.comment_same (id INT) COMMENT 'custom comment'",
            )
            .await?;
            ensure!(
                table_comment(h, "public", "comment_same").await?
                    == Some("public comment".to_string())
            );
            ensure!(
                table_comment(h, "comment_schema", "comment_same").await?
                    == Some("custom comment".to_string())
            );

            // COMMENT is staged with the block and published at COMMIT.
            command(h, "BEGIN").await?;
            command(h, "COMMENT ON TABLE comment_schema.t IS 'in block'").await?;
            command(h, "COMMIT").await?;
            ensure!(
                table_comment(h, "comment_schema", "t").await?
                    == Some("in block".to_string())
            );

            command(h, "BEGIN").await?;
            command(h, "COMMENT ON TABLE comment_schema.t IS 'rolled back'").await?;
            command(h, "ROLLBACK").await?;
            ensure!(
                table_comment(h, "comment_schema", "t").await?
                    == Some("in block".to_string()),
                "ROLLBACK must restore the previous table comment"
            );

            ensure!(
                error_code(h, "COMMENT ON SCHEMA comment_schema IS 'x'").await?
                    == "0A000",
                "schema comments remain refused"
            );

            command(h, "DROP TABLE comment_schema.comment_same").await?;
            command(h, "DROP TABLE public.comment_same").await?;
            command(h, "DROP TABLE comment_schema.t").await?;
            command(h, "DROP SCHEMA comment_schema").await?;
            Ok(())
        })
    })
    .await
}
