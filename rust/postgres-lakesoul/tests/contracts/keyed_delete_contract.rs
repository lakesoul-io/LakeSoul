// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, Result};

use super::{common, files_containing, support};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_rejects_integer_where_parameter() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let before = h.authoritative_snapshot().await?;
            // Send INT4 in Parse and the integer in Bind without asking the
            // server to infer a parameter type first.
            let error = h
                .lake
                .execute_typed(
                    "DELETE FROM pk_items WHERE $1",
                    &[(&1i32, tokio_postgres::types::Type::INT4)],
                )
                .await
                .expect_err("DELETE accepted an INT4 WHERE parameter");
            common::ensure_sqlstate(&error, "42804", "INT4 DELETE WHERE parameter")?;
            assert!(
                h.authoritative_snapshot().await? == before,
                "rejecting an INT4 WHERE parameter must leave rows, metadata and files unchanged"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_rejects_where_only_expressions() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let before = h.authoritative_snapshot().await?;
            // Both are legal in a SELECT list and illegal in a WHERE. The
            // rank form must not become a row filter, and the aggregate form
            // must not collapse to the single row an ungrouped aggregate
            // yields and match everything.
            for (sql, sqlstate, what) in [
                (
                    "DELETE FROM pk_items WHERE (row_number() OVER (ORDER BY id)) = 1",
                    "42P20",
                    "window function in WHERE",
                ),
                (
                    "DELETE FROM pk_items WHERE count(*) > 0",
                    "42803",
                    "aggregate in WHERE",
                ),
            ] {
                let error = h
                    .lake
                    .simple_query(sql)
                    .await
                    .expect_err("DELETE accepted an expression its WHERE rejects");
                common::ensure_sqlstate(&error, sqlstate, what)?;
                let error = h
                    .lake
                    .prepare(sql)
                    .await
                    .expect_err("Parse accepted an expression its WHERE rejects");
                common::ensure_sqlstate(&error, sqlstate, what)?;
            }
            assert!(
                h.authoritative_snapshot().await? == before,
                "a rejected WHERE predicate must leave rows, metadata and files unchanged"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_from_empty_and_null_text_partitions() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let lake = &h.lake;
            lake.batch_execute(
                "CREATE TABLE delete_text_parts (part TEXT, region INTEGER NOT NULL, \
                 id BIGINT NOT NULL, val BIGINT, PRIMARY KEY (id)) \
                 PARTITIONED BY (part, region) WITH (hash_bucket_num = 2)",
            )
            .await?;
            lake.execute(
                "INSERT INTO delete_text_parts VALUES \
                 ('', 1, 1, 10), ('', 1, 2, 20), \
                 (NULL, 1, 1, 10), (NULL, 1, 2, 20), \
                 ('plain', 1, 1, 10), ('plain', 1, 2, 20)",
                &[],
            )
            .await?;
            assert_eq!(
                lake.execute(
                    "DELETE FROM delete_text_parts AS d WHERE d.val = 10 \
                     AND (d.part = '' OR d.part IS NULL OR d.part = 'plain')",
                    &[],
                )
                .await?,
                3,
                "conditional DELETE must visit empty, NULL and ordinary partitions"
            );
            let survivors = [(Some(""), 1, 2), (Some("plain"), 1, 2), (None, 1, 2)];
            assert_delete_text_parts(lake, &survivors).await?;

            let block = h.connect_lake().await?;
            block.batch_execute("BEGIN").await?;
            block
                .execute(
                    "INSERT INTO delete_text_parts VALUES \
                 ('', 2, 1, 10), ('', 2, 2, 20), \
                 (NULL, 2, 1, 10), (NULL, 2, 2, 20)",
                    &[],
                )
                .await?;
            assert_eq!(
                block
                    .execute(
                        "DELETE FROM delete_text_parts WHERE region = 2 AND val = 10",
                        &[],
                    )
                    .await?,
                2,
                "conditional DELETE must scan partitions created by a staged INSERT"
            );
            let staged_survivors = [
                (Some(""), 1, 2),
                (Some("plain"), 1, 2),
                (None, 1, 2),
                (Some(""), 2, 2),
                (None, 2, 2),
            ];
            assert_delete_text_parts(&block, &staged_survivors).await?;
            assert_delete_text_parts(lake, &survivors).await?;
            block.batch_execute("COMMIT").await?;
            assert_delete_text_parts(lake, &staged_survivors).await?;
            Ok(())
        })
    })
    .await
}

async fn assert_delete_text_parts(
    client: &tokio_postgres::Client,
    expected: &[(Option<&str>, i32, i64)],
) -> Result<()> {
    let rows = client
        .query(
            "SELECT part, region, id FROM delete_text_parts ORDER BY region, part NULLS LAST, id",
            &[],
        )
        .await?;
    let actual = rows
        .iter()
        .map(|row| (row.get::<_, Option<&str>>(0), row.get(1), row.get(2)))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_rollback_and_statement_order() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE delete_items (part INTEGER NOT NULL, id BIGINT NOT NULL, \
                     val BIGINT, PRIMARY KEY (id)) PARTITIONED BY (part) \
                     WITH (hash_bucket_num = 2)",
                )
                .await?;
            h.lake
                .execute(
                    "INSERT INTO delete_items VALUES (1, 1, 10), (1, 2, NULL), (2, 1, 10)",
                    &[],
                )
                .await?;
            let lake = h.connect_lake().await?;
            let delete = lake
                .prepare("DELETE FROM public.delete_items AS d WHERE d.part = 1 AND d.val = $1")
                .await?;
            assert_eq!(delete.params(), &[tokio_postgres::types::Type::INT8]);
            let original = vec![(1, 1, Some(10)), (1, 2, None), (2, 1, Some(10))];
            let before = h.authoritative_snapshot().await?;
            assert_eq!(lake.execute(&delete, &[&99i64]).await?, 0);
            assert_eq!(h.authoritative_snapshot().await?, before, "DELETE 0 publishes nothing");
            let error = lake
                .simple_query("SELECT 1; DELETE FROM delete_items")
                .await
                .expect_err("a simple-query batch cannot commit its DELETE");
            common::ensure_sqlstate(&error, "0A000", "DELETE in a simple-query batch")?;
            let error = lake
                .prepare("DELETE FROM delete_items WHERE val")
                .await
                .expect_err("DELETE must not coerce integers to boolean");
            common::ensure_sqlstate(&error, "42804", "non-boolean WHERE")?;
            assert_eq!(delete_items(&lake).await?, original);

            lake.batch_execute("BEGIN").await?;
            assert_eq!(lake.execute(&delete, &[&10i64]).await?, 1);
            assert_eq!(delete_items(&lake).await?, [(1, 2, None), (2, 1, Some(10))]);
            assert_eq!(delete_items(&h.lake).await?, original);
            lake.batch_execute("ROLLBACK").await?;
            assert_eq!(delete_items(&lake).await?, original);
            assert_eq!(
                h.authoritative_snapshot().await?,
                before,
                "ROLLBACK preserves published metadata and every old warehouse file"
            );

            lake.batch_execute("BEGIN").await?;
            assert_eq!(lake.execute(&delete, &[&10i64]).await?, 1);
            // The deleted key is available to INSERT again, and the same key
            // in a different range partition must never have been removed.
            lake.execute(
                "INSERT INTO delete_items VALUES (1, 1, 11), (9, 3, 30)",
                &[],
            )
                .await?;
            assert_eq!(
                lake.execute("DELETE FROM delete_items WHERE part = 9", &[]).await?,
                1,
                "DELETE sees a partition created by an earlier staged INSERT"
            );
            let changed = vec![(1, 1, Some(11)), (1, 2, None), (2, 1, Some(10))];
            assert_eq!(delete_items(&lake).await?, changed);
            assert_eq!(delete_items(&h.lake).await?, original);
            lake.batch_execute("COMMIT").await?;
            assert_eq!(delete_items(&h.lake).await?, changed);

            let messages = lake.simple_query("DELETE FROM delete_items").await?;
            assert!(matches!(
                messages.as_slice(),
                [tokio_postgres::SimpleQueryMessage::CommandComplete(3)]
            ));
            assert!(delete_items(&h.lake).await?.is_empty(), "a Del-only commit is visible");
            let meta = lakesoul_metadata::MetaDataClient::from_env().await?;
            let table = meta
                .get_table_info_by_table_name("delete_items", &h.lake_namespace)
                .await?
                .context("DELETE does not drop the table")?;
            let increment = meta.get_table_changelog(&table.table_id, &Default::default()).await?;
            assert!(
                increment.requires_rebuild,
                "an incremental reader must not replay the replacement as another append"
            );
            Ok(())
        })
    })
    .await
}

async fn delete_items(
    client: &tokio_postgres::Client,
) -> Result<Vec<(i32, i64, Option<i64>)>> {
    Ok(client
        .query(
            "SELECT part, id, val FROM delete_items ORDER BY part, id",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_version_conflict_keeps_the_old_files() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE delete_race (id BIGINT PRIMARY KEY, label TEXT)",
                )
                .await?;
            h.lake
                .execute(
                    "INSERT INTO delete_race VALUES (1, 'delete_race_old'), (2, 'keep')",
                    &[],
                )
                .await?;
            let old = files_containing(&h.warehouse_dir, b"delete_race_old")?;
            assert!(!old.is_empty(), "seed wrote at least one identifiable file");
            let lake = h.connect_lake().await?;
            lake.batch_execute("BEGIN").await?;
            assert_eq!(
                lake.execute("DELETE FROM delete_race WHERE id = 1", &[])
                    .await?,
                1
            );
            h.lake
                .execute("INSERT INTO delete_race VALUES (3, 'peer')", &[])
                .await?;
            let error = lake
                .batch_execute("COMMIT")
                .await
                .expect_err("stale DELETE");
            common::ensure_sqlstate(&error, "40001", "DELETE loses its partition CAS")?;
            assert_eq!(files_containing(&h.warehouse_dir, b"delete_race_old")?, old);
            let ids = h
                .lake
                .query("SELECT id FROM delete_race ORDER BY id", &[])
                .await?
                .iter()
                .map(|row| row.get::<_, i64>(0))
                .collect::<Vec<_>>();
            assert_eq!(ids, [1, 2, 3]);
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_prepared_target_cannot_be_recreated() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let ddl = "CREATE TABLE delete_identity (id BIGINT PRIMARY KEY)";
            h.lake.batch_execute(ddl).await?;
            let prepared = h
                .lake
                .prepare("DELETE FROM delete_identity WHERE id = $1")
                .await?;
            let other = h.connect_lake().await?;
            other.batch_execute("DROP TABLE delete_identity").await?;
            other.batch_execute(ddl).await?;
            other
                .execute("INSERT INTO delete_identity VALUES (1)", &[])
                .await?;
            let error = h
                .lake
                .execute(&prepared, &[&1i64])
                .await
                .expect_err("the old plan must not delete from the new table");
            common::ensure_sqlstate(&error, "42P01", "prepared DELETE target recreated")?;
            let count: i64 = other
                .query_one("SELECT count(*) FROM delete_identity", &[])
                .await?
                .get(0);
            assert_eq!(count, 1);
            Ok(())
        })
    })
    .await
}
