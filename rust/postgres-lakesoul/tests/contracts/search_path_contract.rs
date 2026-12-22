// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `search_path` contracts: unqualified relation resolution, session state and
//! the DDL/DML paths that must follow it.

use anyhow::{Context, Result, bail, ensure};

use crate::support::{self, Harness};

async fn command(h: &Harness, sql: &str) -> Result<()> {
    h.lake
        .batch_execute(sql)
        .await
        .with_context(|| format!("execute {sql}"))
}

async fn scalar(h: &Harness, sql: &str) -> Result<i64> {
    h.lake
        .query_one(sql, &[])
        .await
        .with_context(|| format!("query {sql}"))
        .map(|row| row.get(0))
}

async fn text(h: &Harness, sql: &str) -> Result<String> {
    text_opt(h, sql)
        .await
        .map(|value| value.unwrap_or_default())
}

async fn text_opt(h: &Harness, sql: &str) -> Result<Option<String>> {
    h.lake
        .query_one(sql, &[])
        .await
        .with_context(|| format!("query {sql}"))
        .map(|row| row.get(0))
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
async fn search_path_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(h, "CREATE SCHEMA sp_marts").await?;
            command(h, "CREATE TABLE public.sp_t (id INT PRIMARY KEY)").await?;
            command(h, "CREATE TABLE sp_marts.sp_t (id INT PRIMARY KEY)").await?;
            command(h, "CREATE TABLE sp_marts.sp_only (id INT PRIMARY KEY)").await?;
            command(h, "INSERT INTO sp_marts.sp_only VALUES (5)").await?;
            command(h, "INSERT INTO public.sp_t VALUES (1), (2)").await?;
            command(h, "INSERT INTO sp_marts.sp_t VALUES (10)").await?;

            // Default path still resolves public.
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);
            ensure!(text(h, "SELECT current_schema()").await? == "public");

            command(h, "SET search_path = sp_marts, public").await?;
            let shown = text(h, "SHOW search_path").await?;
            ensure!(shown == "sp_marts, public", "SHOW returned {shown:?}");
            ensure!(
                text(h, "SELECT current_setting('search_path')").await?
                    == "sp_marts, public"
            );
            ensure!(
                text(
                    h,
                    "SELECT setting FROM pg_settings WHERE name = 'search_path'"
                )
                .await?
                    == "sp_marts, public"
            );
            ensure!(text(h, "SELECT current_schema()").await? == "sp_marts");
            // The first schema wins even though public has the same name.
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 1);
            ensure!(scalar(h, "SELECT count(*) FROM public.sp_t").await? == 2);
            let schemas = text(h, "SELECT current_schemas(false)::text").await?;
            ensure!(
                schemas.contains("sp_marts") && schemas.contains("public"),
                "current_schemas returned {schemas:?}"
            );
            let implicit = text(h, "SELECT current_schemas(true)::text").await?;
            ensure!(
                implicit.contains("pg_catalog") && implicit.contains("sp_marts"),
                "current_schemas(true) returned {implicit:?}"
            );

            // Path order changes the target.
            command(h, "SET search_path = public, sp_marts").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);
            ensure!(text(h, "SELECT current_schema()").await? == "public");

            // DDL creates in the first existing schema.
            command(h, "SET search_path = sp_marts, public").await?;
            command(h, "CREATE TABLE sp_created (id INT PRIMARY KEY)").await?;
            ensure!(
                scalar(
                    h,
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_schema = 'public' AND table_name = 'sp_created'"
                )
                .await?
                    == 0
            );
            ensure!(scalar(h, "SELECT count(*) FROM sp_created").await? == 0);
            ensure!(
                scalar(
                    h,
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_schema = 'sp_marts' AND table_name = 'sp_created'"
                )
                .await?
                    == 1
            );
            command(h, "INSERT INTO sp_created VALUES (7)").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_created").await? == 1);
            ensure!(
                scalar(
                    h,
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_schema = 'public' AND table_name = 'sp_created'"
                )
                .await?
                    == 0
            );

            // DROP TABLE IF EXISTS must not fall back to public.
            command(h, "SET search_path = sp_marts").await?;
            ensure!(
                scalar(h, "SELECT count(*) FROM public.sp_t").await? == 2,
                "explicit public must stay reachable"
            );
            command(h, "DROP TABLE IF EXISTS sp_absent").await?;
            ensure!(
                error_code(h, "DROP TABLE sp_absent").await? == "42P01",
                "a missing unqualified table must not resolve to public"
            );
            command(h, "DROP TABLE sp_created").await?;

            // DML targets follow the path too.
            command(h, "SET search_path = sp_marts, public").await?;
            command(h, "INSERT INTO sp_t VALUES (11)").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);
            ensure!(scalar(h, "SELECT count(*) FROM public.sp_t").await? == 2);
            command(h, "CREATE TABLE sp_dml (id INT PRIMARY KEY, value INT)").await?;
            command(h, "INSERT INTO sp_dml VALUES (1, 1)").await?;
            command(h, "UPDATE sp_dml SET value = 2 WHERE id = 1").await?;
            ensure!(
                scalar(h, "SELECT value::bigint FROM sp_dml WHERE id = 1").await? == 2
            );
            command(h, "DELETE FROM sp_dml WHERE id = 1").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_dml").await? == 0);
            command(h, "DROP TABLE sp_dml").await?;

            // DDL lookup, comments and indexes follow the path.
            command(h, "CREATE TABLE sp_ddl (id BIGINT PRIMARY KEY, body TEXT)").await?;
            command(h, "CREATE INDEX sp_ddl_body ON sp_ddl USING gin (body)").await?;
            ensure!(
                scalar(
                    h,
                    "SELECT count(*) FROM pg_indexes \
                     WHERE schemaname = 'sp_marts' AND tablename = 'sp_ddl' \
                       AND indexname = 'sp_ddl_body'"
                )
                .await?
                    == 1
            );
            command(h, "COMMENT ON TABLE sp_ddl IS 'from search_path'").await?;
            ensure!(
                text_opt(
                    h,
                    "SELECT obj_description(c.oid, 'pg_class') \
                     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'sp_marts' AND c.relname = 'sp_ddl'"
                )
                .await?
                    == Some("from search_path".to_string())
            );
            command(h, "COMMENT ON COLUMN sp_ddl.body IS 'body comment'").await?;
            ensure!(
                text_opt(
                    h,
                    "SELECT col_description(a.attrelid, a.attnum) \
                     FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'sp_marts' AND c.relname = 'sp_ddl' \
                       AND a.attname = 'body'"
                )
                .await?
                    == Some("body comment".to_string())
            );

            // String table arguments follow the path too.
            h.lake.simple_query("SHOW TAGS sp_ddl").await?;
            let rebuild =
                text(h, "SELECT lakesoul_rebuild_index('sp_ddl', 'text')").await?;
            ensure!(
                rebuild.contains("text_shards"),
                "rebuild report {rebuild:?}"
            );
            command(h, "DROP INDEX sp_ddl_body").await?;
            command(h, "ALTER TABLE sp_ddl ADD COLUMN extra INT").await?;
            command(h, "DROP TABLE sp_ddl").await?;

            // A view binds the schema at creation time, even after the path
            // moves on.
            command(h, "CREATE VIEW sp_v AS SELECT * FROM sp_t").await?;
            command(h, "SET search_path = public, pg_catalog").await?;
            let viewdef =
                text(h, "SELECT pg_get_viewdef('sp_marts.sp_v'::regclass)").await?;
            ensure!(viewdef.contains("sp_marts"), "viewdef {viewdef:?}");
            ensure!(scalar(h, "SELECT count(*) FROM sp_marts.sp_v").await? == 2);
            command(h, "SET search_path = public, sp_marts").await?;
            command(h, "DROP VIEW sp_v").await?;

            // A temporary table shadows every persistent table with its name,
            // and CREATE TEMP TABLE itself ignores the persistent path.
            command(h, "SET search_path = sp_marts").await?;
            command(h, "CREATE TEMP TABLE sp_t AS SELECT 99 AS id").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 1);
            ensure!(
                scalar(h, "SELECT count(*) FROM public.sp_t").await? == 2,
                "public.sp_t must not resolve to the temporary table"
            );
            command(h, "DROP TABLE sp_t").await?;
            command(h, "SET search_path = sp_marts, public").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);

            // Empty path: only temp/catalog, never public.
            command(h, "SET search_path = ''").await?;
            ensure!(text(h, "SHOW search_path").await?.is_empty());
            ensure!(text(h, "SELECT (current_schema() IS NULL)::text").await? == "true");
            ensure!(
                error_code(h, "SELECT * FROM sp_t").await? == "42P01",
                "an empty path must not fall back to public"
            );
            ensure!(scalar(h, "SELECT count(*) FROM public.sp_t").await? == 2);

            // RESET restores the startup path.
            command(h, "RESET search_path").await?;
            ensure!(text(h, "SHOW search_path").await? == "public, pg_catalog");
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);

            // One-part regclass lookups follow the full path, not only
            // current_schema(). sp_only exists only in sp_marts.
            command(h, "SET search_path = public, sp_marts").await?;
            // CTE and subquery relations follow the path as well.
            ensure!(
                scalar(
                    h,
                    "WITH cte AS (SELECT * FROM sp_only) SELECT count(*) FROM cte"
                )
                .await?
                    == 1
            );
            ensure!(
                scalar(h, "SELECT count(*) FROM (SELECT * FROM sp_only) x").await? == 1
            );
            let reg = text(
                h,
                "SELECT (((('sp_only'::regclass)::oid = c.oid)))::text \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = 'sp_marts' AND c.relname = 'sp_only'",
            )
            .await?;
            ensure!(reg == "true", "regclass resolved to {reg:?}");

            h.lake
                .simple_query("SET search_path = sp_marts; SELECT count(*) FROM sp_only")
                .await?;
            ensure!(text(h, "SELECT current_schema()").await? == "sp_marts");
            command(h, "SET SCHEMA 'sp_marts'").await?;
            ensure!(text(h, "SELECT current_schema()").await? == "sp_marts");
            ensure!(scalar(h, "SELECT count(*) FROM sp_only").await? == 1);
            command(h, "SET SCHEMA 'public'").await?;

            // set_config is the pg_dump entry point for a search path.
            command(
                h,
                "SELECT set_config('search_path', 'sp_marts, public', false)",
            )
            .await?;
            ensure!(text(h, "SELECT current_schema()").await? == "sp_marts");
            ensure!(scalar(h, "SELECT count(*) FROM sp_t").await? == 2);
            command(h, "RESET search_path").await?;
            ensure!(text(h, "SELECT current_schema()").await? == "public");
            command(h, "SET search_path = sp_marts").await?;
            command(h, "SET search_path = DEFAULT").await?;
            ensure!(text(h, "SHOW search_path").await? == "public, pg_catalog");
            command(h, "SET search_path = sp_marts").await?;
            command(h, "RESET ALL").await?;
            ensure!(text(h, "SHOW search_path").await? == "public, pg_catalog");
            command(h, "SET search_path = sp_marts").await?;
            command(h, "DISCARD ALL").await?;
            ensure!(text(h, "SHOW search_path").await? == "public, pg_catalog");

            // Outside a block, SET LOCAL warns 25P01 and changes nothing.
            command(h, "SET LOCAL search_path = sp_marts").await?;
            ensure!(text(h, "SHOW search_path").await? == "public, pg_catalog");

            // TRUNCATE resolves its target through the same path.
            command(h, "SET search_path = public, sp_marts").await?;
            command(h, "TRUNCATE sp_only").await?;
            ensure!(scalar(h, "SELECT count(*) FROM sp_only").await? == 0);
            command(h, "DROP TABLE sp_marts.sp_only").await?;
            command(h, "DROP TABLE sp_marts.sp_t").await?;
            command(h, "DROP TABLE public.sp_t").await?;
            command(h, "DROP SCHEMA sp_marts").await?;
            ensure!(
                scalar(
                    h,
                    "SELECT count(*) FROM pg_namespace \
                     WHERE nspname = 'lakesoul_search_path_miss'"
                )
                .await?
                    == 0,
                "the internal miss schema must stay hidden"
            );
            Ok(())
        })
    })
    .await
}
