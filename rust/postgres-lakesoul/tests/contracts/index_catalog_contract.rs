// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL catalog and DDL contracts for LakeSoul's vector/text indexes.

use crate::support::{self, Harness};

use anyhow::{Context, Result, bail, ensure};

async fn command(h: &Harness, sql: &str) -> Result<()> {
    h.lake
        .batch_execute(sql)
        .await
        .with_context(|| format!("execute {sql}"))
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

async fn properties(h: &Harness, table: &str) -> Result<String> {
    let info = h
        .meta()
        .get_table_info_by_schema_and_table_name(table, &h.lake_namespace, "public")
        .await?
        .with_context(|| format!("table {table}"))?;
    Ok(info.properties)
}

/// `pg_indexes`, `pg_class` and `pg_index` report the same declarations,
/// including PostgreSQL's default name for an unnamed declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_catalog_rows() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_cat (\
                   id BIGINT NOT NULL PRIMARY KEY,\
                   body TEXT,\
                   embedding vector(4))",
            )
            .await?;
            command(
                h,
                "INSERT INTO idx_cat VALUES \
                   (1, 'apple', '[1,0,0,0]'), (2, 'banana', '[0,1,0,0]')",
            )
            .await?;
            command(h, "CREATE INDEX idx_cat_body ON idx_cat USING gin (body)").await?;
            command(h, "CREATE INDEX ON idx_cat USING hnsw (embedding)").await?;

            let indexes = h
                .lake
                .query(
                    "SELECT indexname, indexdef FROM pg_indexes \
                     WHERE schemaname = 'public' AND tablename = 'idx_cat' \
                     ORDER BY indexname",
                    &[],
                )
                .await?;
            ensure!(indexes.len() == 2, "expected two indexes: {indexes:?}");
            ensure!(indexes[0].get::<_, String>(0) == "idx_cat_body");
            ensure!(
                indexes[0].get::<_, String>(1).contains("USING gin"),
                "text indexdef: {}",
                indexes[0].get::<_, String>(1)
            );
            ensure!(indexes[1].get::<_, String>(0) == "idx_cat_embedding_idx");
            ensure!(
                indexes[1].get::<_, String>(1).contains("USING hnsw"),
                "vector indexdef: {}",
                indexes[1].get::<_, String>(1)
            );

            let classes = h
                .lake
                .query(
                    "SELECT c.relname, c.relkind \
                     FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'public' \
                       AND c.relname IN ('idx_cat_body', 'idx_cat_embedding_idx') \
                     ORDER BY c.relname",
                    &[],
                )
                .await?;
            ensure!(classes.len() == 2, "expected two index relations");
            ensure!(
                classes
                    .iter()
                    .all(|row| row.get::<_, String>(1) == "i"),
                "index relations must have relkind i"
            );

            let has_index: bool = h
                .lake
                .query_one(
                    "SELECT relhasindex FROM pg_catalog.pg_class \
                     WHERE relname = 'idx_cat'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(has_index, "the table must report relhasindex");

            let pg_index = h
                .lake
                .query(
                    "SELECT c.relname, i.indisunique, i.indisprimary, i.indisvalid, i.indkey \
                     FROM pg_catalog.pg_index i \
                     JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
                     JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
                     WHERE t.relname = 'idx_cat' ORDER BY c.relname",
                    &[],
                )
                .await?;
            ensure!(pg_index.len() == 2, "expected two pg_index rows");
            ensure!(pg_index[0].get::<_, String>(0) == "idx_cat_body");
            ensure!(!pg_index[0].get::<_, bool>(1));
            ensure!(!pg_index[0].get::<_, bool>(2));
            ensure!(pg_index[0].get::<_, bool>(3));
            ensure!(
                pg_index[0].get::<_, String>(4) == "2",
                "body is the second column: {}",
                pg_index[0].get::<_, String>(4)
            );
            ensure!(pg_index[1].get::<_, String>(0) == "idx_cat_embedding_idx");
            ensure!(
                pg_index[1].get::<_, String>(4) == "3",
                "embedding is the third column"
            );

            let definition: String = h
                .lake
                .query_one(
                    "SELECT pg_catalog.pg_get_indexdef(c.oid) \
                     FROM pg_catalog.pg_class c WHERE c.relname = 'idx_cat_body'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(definition.contains("USING gin"));
            let pretty: String = h
                .lake
                .query_one(
                    "SELECT pg_catalog.pg_get_indexdef(c.oid, 0, true) \
                     FROM pg_catalog.pg_class c WHERE c.relname = 'idx_cat_body'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(definition == pretty);
            let regclass: Option<String> = h
                .lake
                .query_one(
                    "SELECT pg_catalog.pg_get_indexdef('idx_cat_body'::regclass)",
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                regclass.as_deref() == Some(definition.as_str()),
                "regclass lookup: {regclass:?}"
            );

            // A name that is already a relation is refused.
            ensure!(
                error_code(h, "CREATE INDEX idx_cat ON idx_cat USING gin (body)").await?
                    == "42P07",
                "index name must not collide with a table"
            );
            ensure!(
                error_code(
                    h,
                    "CREATE INDEX idx_cat_body ON idx_cat USING hnsw (embedding)"
                )
                .await?
                    == "42P07",
                "index names are unique per schema"
            );
            ensure!(
                error_code(h, "CREATE TABLE idx_cat_body (x INT)").await? == "42P07",
                "a table must not reuse an index name"
            );
            command(h, "CREATE VIEW idx_cat_view AS SELECT 1 AS x").await?;
            ensure!(
                error_code(
                    h,
                    "CREATE INDEX idx_cat_view ON idx_cat USING gin (body)"
                )
                .await?
                    == "42P07",
                "an index must not reuse a view name"
            );
            command(h, "DROP VIEW idx_cat_view").await?;

            command(h, "DROP TABLE idx_cat").await?;
            Ok(())
        })
    })
    .await
}

/// Replaying either catalog definition must not silently switch IP to L2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_index_definition() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_ip (id BIGINT NOT NULL PRIMARY KEY, embedding vector(4))",
            )
            .await?;
            command(
                h,
                "CREATE INDEX idx_ip_embedding ON idx_ip USING hnsw (embedding vector_ip_ops)",
            )
            .await?;
            let row = h
                .lake
                .query_one(
                    "SELECT indexdef, pg_catalog.pg_get_indexdef('idx_ip_embedding'::regclass) \
                     FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_ip_embedding'",
                    &[],
                )
                .await?;
            let definition: String = row.get(0);
            ensure!(definition.ends_with(r#"USING hnsw ("embedding" vector_ip_ops)"#), "{definition}");
            ensure!(row.get::<_, String>(1) == definition);
            Ok(())
        })
    })
    .await
}

/// A declaration created by another engine has no name and is reported under
/// PostgreSQL's default name; DROP INDEX can still resolve it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_index_names_and_drop() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_auto (\
                   id BIGINT NOT NULL PRIMARY KEY,\
                   body TEXT,\
                   title TEXT,\
                   v vector(4))\
                 WITH (vector_index_columns = '[{\"column\":\"v\",\"dim\":4}]',\
                       text_index_columns = '[{\"column\":\"body\"},{\"column\":\"title\"}]')",
            )
            .await?;
            command(
                h,
                "INSERT INTO idx_auto VALUES \
                   (1, 'apple', 'apple title', '[1,0,0,0]'),\
                   (2, 'banana', 'banana title', '[0,1,0,0]')",
            )
            .await?;

            let names: Vec<String> = h
                .lake
                .query(
                    "SELECT indexname FROM pg_indexes \
                     WHERE tablename = 'idx_auto' ORDER BY indexname",
                    &[],
                )
                .await?
                .iter()
                .map(|row| row.get::<_, String>(0))
                .collect();
            ensure!(
                names
                    == vec![
                        "idx_auto_body_idx".to_string(),
                        "idx_auto_title_idx".to_string(),
                        "idx_auto_v_idx".to_string(),
                    ],
                "default names: {names:?}"
            );

            // DROP INDEX removes only that column's declaration and shards.
            command(h, "REINDEX INDEX idx_auto_body_idx").await?;
            // The extended protocol (prepare/execute) takes the same path.
            h.lake.execute("DROP INDEX idx_auto_body_idx", &[]).await?;
            let remaining = properties(h, "idx_auto").await?;
            ensure!(
                !remaining.contains("body") && remaining.contains("title"),
                "only the body text declaration must be removed: {remaining}"
            );
            let after_body: Vec<String> = h
                .lake
                .query(
                    "SELECT indexname FROM pg_indexes \
                     WHERE tablename = 'idx_auto' ORDER BY indexname",
                    &[],
                )
                .await?
                .iter()
                .map(|row| row.get::<_, String>(0))
                .collect();
            ensure!(
                after_body
                    == vec![
                        "idx_auto_title_idx".to_string(),
                        "idx_auto_v_idx".to_string(),
                    ],
                "the title index must survive the body drop: {after_body:?}"
            );
            command(h, "DROP INDEX idx_auto_title_idx").await?;
            ensure!(
                !properties(h, "idx_auto")
                    .await?
                    .contains("text_index_columns"),
                "text declaration must be removed"
            );
            let report = h
                .lake
                .query_one("SELECT lakesoul_rebuild_index('idx_auto', 'text')", &[])
                .await?
                .get::<_, String>(0);
            ensure!(
                report.contains("\"text_shards\":0"),
                "no text shard may remain: {report}"
            );
            // Re-creating the same name clears the drop tombstone.
            command(
                h,
                "CREATE INDEX idx_auto_title_idx ON idx_auto USING gin (title)",
            )
            .await?;
            let text = h
                .lake
                .query(
                    "SELECT id FROM idx_auto WHERE text_match(title, 'title') ORDER BY id",
                    &[],
                )
                .await?;
            ensure!(text.len() == 2, "text search after re-creating the index");
            command(h, "DROP INDEX idx_auto_title_idx").await?;

            // DROP INDEX cannot be rolled back, so it is refused inside a
            // transaction block.
            command(h, "BEGIN").await?;
            ensure!(
                error_code(h, "DROP INDEX idx_auto_v_idx").await? == "0A000",
                "DROP INDEX must be refused inside a transaction"
            );
            command(h, "ROLLBACK").await?;

            command(h, "DROP INDEX CONCURRENTLY idx_auto_v_idx").await?;
            ensure!(
                !properties(h, "idx_auto")
                    .await?
                    .contains("vector_index_columns"),
                "vector declaration must be removed"
            );
            let vector = h
                .lake
                .query(
                    "SELECT id FROM idx_auto \
                     ORDER BY v <-> '[1,0,0,0]'::vector(4) LIMIT 1",
                    &[],
                )
                .await?;
            ensure!(
                vector[0].get::<_, i64>(0) == 1,
                "the exact ordered scan must answer after the drop"
            );

            // IF EXISTS is a no-op; a missing name and a table name keep
            // PostgreSQL's SQLSTATEs.
            command(h, "DROP INDEX IF EXISTS idx_auto_missing").await?;
            ensure!(
                error_code(h, "DROP INDEX idx_auto_missing").await? == "42704",
                "missing index must be 42704"
            );
            ensure!(
                error_code(h, "DROP INDEX idx_auto").await? == "42809",
                "a table is not an index"
            );
            command(h, "DROP TABLE idx_auto").await?;
            Ok(())
        })
    })
    .await
}

/// The index catalog resolves custom schemas independently from `public`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_schema_index_catalog() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(h, "CREATE SCHEMA idx_marts").await?;
            command(
                h,
                "CREATE TABLE idx_marts.docs (\
                   id BIGINT NOT NULL PRIMARY KEY, v vector(4))",
            )
            .await?;
            command(
                h,
                "INSERT INTO idx_marts.docs VALUES \
                   (1, '[1,0,0,0]'), (2, '[0,1,0,0]')",
            )
            .await?;
            command(
                h,
                "CREATE INDEX marts_v_idx ON idx_marts.docs USING hnsw (v)",
            )
            .await?;

            let row = h
                .lake
                .query_one(
                    "SELECT schemaname, tablename, indexname FROM pg_indexes \
                     WHERE schemaname = 'idx_marts' AND tablename = 'docs'",
                    &[],
                )
                .await?;
            ensure!(row.get::<_, String>(0) == "idx_marts");
            ensure!(row.get::<_, String>(1) == "docs");
            ensure!(row.get::<_, String>(2) == "marts_v_idx");

            // The same name is free in public; the unqualified form resolves
            // through public and must not find the custom-schema index.
            ensure!(
                error_code(h, "DROP INDEX marts_v_idx").await? == "42704",
                "unqualified names resolve through public"
            );
            command(h, "REINDEX INDEX idx_marts.marts_v_idx").await?;
            command(h, "DROP INDEX idx_marts.marts_v_idx").await?;
            ensure!(
                h.lake
                    .query(
                        "SELECT indexname FROM pg_indexes WHERE schemaname = 'idx_marts'",
                        &[],
                    )
                    .await?
                    .is_empty(),
                "the custom-schema index must be gone"
            );

            command(h, "DROP TABLE idx_marts.docs").await?;
            command(h, "DROP SCHEMA idx_marts").await?;
            Ok(())
        })
    })
    .await
}

/// `REINDEX INDEX` rebuilds one declaration and leaves its siblings alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reindex_index_rebuilds_one_column() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_reindex (\
                   id BIGINT NOT NULL PRIMARY KEY,\
                   v1 vector(4), v2 vector(4))",
            )
            .await?;
            command(
                h,
                "INSERT INTO idx_reindex VALUES \
                   (1, '[1,0,0,0]', '[0,1,0,0]'), (2, '[0,1,0,0]', '[1,0,0,0]')",
            )
            .await?;
            command(
                h,
                "CREATE INDEX idx_reindex_v1 ON idx_reindex USING hnsw (v1)",
            )
            .await?;
            command(
                h,
                "CREATE INDEX idx_reindex_v2 ON idx_reindex USING hnsw (v2)",
            )
            .await?;
            command(h, "REINDEX INDEX idx_reindex_v1").await?;

            let names = h
                .lake
                .query(
                    "SELECT indexname FROM pg_indexes \
                     WHERE tablename = 'idx_reindex' ORDER BY indexname",
                    &[],
                )
                .await?;
            ensure!(
                names
                    .iter()
                    .map(|row| row.get::<_, String>(0))
                    .collect::<Vec<_>>()
                    == vec!["idx_reindex_v1".to_string(), "idx_reindex_v2".to_string()],
                "REINDEX INDEX must keep both declarations: {names:?}"
            );
            for (column, expected) in [("v1", 1i64), ("v2", 2i64)] {
                let row = h
                    .lake
                    .query_one(
                        &format!(
                            "SELECT id FROM idx_reindex \
                             ORDER BY {column} <-> '[1,0,0,0]'::vector(4) LIMIT 1"
                        ),
                        &[],
                    )
                    .await?;
                ensure!(
                    row.get::<_, i64>(0) == expected,
                    "unexpected {column} order after REINDEX INDEX"
                );
            }
            ensure!(
                error_code(h, "REINDEX INDEX idx_reindex_missing").await? == "42704",
                "missing index must be 42704"
            );

            command(h, "DROP TABLE idx_reindex").await?;
            Ok(())
        })
    })
    .await
}

/// `ALTER TABLE ... SET` rewrites the declaration from column parameters; it
/// must keep the PostgreSQL name assigned by CREATE INDEX.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_table_keeps_index_name() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_alter (\
                   id BIGINT NOT NULL PRIMARY KEY, v vector(4))",
            )
            .await?;
            command(
                h,
                "INSERT INTO idx_alter VALUES (1, '[1,0,0,0]'), (2, '[0,1,0,0]')",
            )
            .await?;
            command(h, "CREATE INDEX alter_v_idx ON idx_alter USING hnsw (v)").await?;
            command(
                h,
                "ALTER TABLE idx_alter SET \
                 (vector_index_columns = '[{\"column\":\"v\",\"dim\":4}]')",
            )
            .await?;
            let name: String = h
                .lake
                .query_one(
                    "SELECT indexname FROM pg_indexes WHERE tablename = 'idx_alter'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(
                name == "alter_v_idx",
                "ALTER TABLE must keep the stored index name: {name}"
            );
            command(h, "REINDEX TABLE idx_alter").await?;
            command(h, "DROP TABLE idx_alter").await?;
            Ok(())
        })
    })
    .await
}

/// A deferred vector declaration is a valid relation but an invalid index
/// until REINDEX builds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_index_reports_invalid() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            command(
                h,
                "CREATE TABLE idx_deferred (\
                   id BIGINT NOT NULL PRIMARY KEY, v vector(4))",
            )
            .await?;
            command(h, "INSERT INTO idx_deferred VALUES (1, '[1,0,0,0]')").await?;
            command(
                h,
                "ALTER TABLE idx_deferred SET (index_maintenance = 'deferred')",
            )
            .await?;
            command(
                h,
                "CREATE INDEX deferred_v_idx ON idx_deferred USING hnsw (v)",
            )
            .await?;
            let invalid: bool = h
                .lake
                .query_one(
                    "SELECT i.indisvalid FROM pg_index i \
                     JOIN pg_class c ON c.oid = i.indexrelid \
                     WHERE c.relname = 'deferred_v_idx'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(!invalid, "a deferred index starts invalid");
            command(h, "REINDEX INDEX deferred_v_idx").await?;
            let valid: bool = h
                .lake
                .query_one(
                    "SELECT i.indisvalid FROM pg_index i \
                     JOIN pg_class c ON c.oid = i.indexrelid \
                     WHERE c.relname = 'deferred_v_idx'",
                    &[],
                )
                .await?
                .get(0);
            ensure!(valid, "REINDEX INDEX must mark the index valid");
            command(h, "DROP TABLE idx_deferred").await?;
            Ok(())
        })
    })
    .await
}
