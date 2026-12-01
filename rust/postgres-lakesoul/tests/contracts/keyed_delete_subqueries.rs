// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::Result;

use super::{common, support};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_with_membership_subqueries() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE delete_subquery_items \
                     (part TEXT, id BIGINT NOT NULL PRIMARY KEY, val BIGINT) \
                     PARTITIONED BY (part) WITH (hash_bucket_num = 2)",
                )
                .await?;
            h.reference
                .batch_execute(
                    "CREATE TABLE delete_subquery_items (part TEXT, id BIGINT, val BIGINT)",
                )
                .await?;
            for client in [&h.lake, &h.reference] {
                client
                    .batch_execute("CREATE TABLE delete_subquery_rhs (val BIGINT)")
                    .await?;
                client
                    .execute("INSERT INTO delete_subquery_rhs VALUES (10), (10)", &[])
                    .await?;
                client
                    .execute(
                        "INSERT INTO delete_subquery_items VALUES \
                         ('', 1, 10), ('', 2, 30), \
                         (NULL, 1, 10), ('plain', 1, 20), ('plain', 2, 30)",
                        &[],
                    )
                    .await?;
                let commands = client
                    .simple_query(
                        "DELETE FROM delete_subquery_items AS d WHERE d.val IN \
                         (SELECT r.val FROM delete_subquery_rhs AS r)",
                    )
                    .await?;
                assert!(matches!(
                    commands.as_slice(),
                    [tokio_postgres::SimpleQueryMessage::CommandComplete(2)]
                ));
                assert_subquery_survivors(
                    client,
                    &[(Some(""), 2), (Some("plain"), 1), (Some("plain"), 2)],
                )
                .await?;
            }

            let lake_block = h.connect_lake().await?;
            let before = [(Some(""), 2), (Some("plain"), 1), (Some("plain"), 2)];
            let after = [(Some(""), 2), (Some("evidence"), 40), (Some("plain"), 2)];
            for client in [&lake_block, &h.reference] {
                client.batch_execute("BEGIN").await?;
                client
                    .execute(
                        "INSERT INTO delete_subquery_items VALUES \
                         ('evidence', 40, 20), ('new', 1, 20)",
                        &[],
                    )
                    .await?;
                let stmt = client
                    .prepare(
                        "DELETE FROM delete_subquery_items AS d \
                         WHERE (d.part = 'plain' OR d.part = 'new') AND EXISTS \
                         (SELECT 1 FROM delete_subquery_items AS q \
                          WHERE q.id = $1 AND q.part = 'evidence' AND q.val = d.val)",
                    )
                    .await?;
                assert_eq!(stmt.params(), &[tokio_postgres::types::Type::INT8]);
                assert_eq!(client.execute(&stmt, &[&40i64]).await?, 2);
                assert_subquery_survivors(client, &after).await?;
                assert_subquery_survivors(&h.lake, &before).await?;
                client.batch_execute("ROLLBACK").await?;
                assert_subquery_survivors(client, &before).await?;
            }
            Ok(())
        })
    })
    .await
}

async fn assert_subquery_survivors(
    client: &tokio_postgres::Client,
    expected: &[(Option<&str>, i64)],
) -> Result<()> {
    let rows = client
        .query(
            "SELECT part, id FROM delete_subquery_items ORDER BY part NULLS LAST, id",
            &[],
        )
        .await?;
    let survivors: Vec<_> = rows
        .iter()
        .map(|row| (row.get::<_, Option<&str>>(0), row.get(1)))
        .collect();
    assert_eq!(survivors, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_not_in_preserves_sql_null_semantics() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            for client in [&h.lake, &h.reference] {
                client
                    .batch_execute(
                        "CREATE TABLE delete_not_in_items \
                         (id BIGINT NOT NULL PRIMARY KEY, val BIGINT, flag BOOLEAN NOT NULL)",
                    )
                    .await?;
                client
                    .batch_execute("CREATE TABLE delete_not_in_rhs (val BIGINT, kind INTEGER)")
                    .await?;
                client
                    .execute(
                        "INSERT INTO delete_not_in_items VALUES \
                         (1, 10, false), (2, 20, false), (3, NULL, false)",
                        &[],
                    )
                    .await?;
                client
                    .execute(
                        "INSERT INTO delete_not_in_rhs VALUES (10, 1), (NULL, 2)",
                        &[],
                    )
                    .await?;
                let sql = "DELETE FROM delete_not_in_items WHERE val NOT IN \
                           (SELECT val FROM delete_not_in_rhs WHERE kind = $1)";
                let stmt = client.prepare(sql).await?;
                assert_eq!(client.execute(&stmt, &[&2i32]).await?, 0);
                assert_eq!(client.execute(&stmt, &[&1i32]).await?, 1);
                let survivors = client
                    .query("SELECT id FROM delete_not_in_items ORDER BY id", &[])
                    .await?
                    .iter()
                    .map(|row| row.get::<_, i64>(0))
                    .collect::<Vec<_>>();
                assert_eq!(survivors, [1, 3]);
                // NOT IN over an empty set is true even for a NULL left operand.
                assert_eq!(client.execute(&stmt, &[&0i32]).await?, 2);
                assert!(
                    client.query("SELECT id FROM delete_not_in_items", &[]).await?.is_empty()
                );
            }

            for client in [&h.lake, &h.reference] {
                client
                    .execute("INSERT INTO delete_not_in_items VALUES (4, 20, false)", &[])
                    .await?;
            }
            let unsafe_sql = "DELETE FROM delete_not_in_items WHERE flag OR val NOT IN \
                              (SELECT val FROM delete_not_in_rhs)";
            assert_eq!(h.reference.execute(unsafe_sql, &[]).await?, 0);
            let before = h.authoritative_snapshot().await?;
            let error = h.lake.simple_query(unsafe_sql).await
                .expect_err("accepted nullable mark join");
            common::ensure_sqlstate(&error, "0A000", "DELETE with nested NOT IN")?;
            let error = h.lake.prepare(unsafe_sql).await
                .expect_err("Parse accepted nullable mark join");
            common::ensure_sqlstate(&error, "0A000", "Parse DELETE with nested NOT IN")?;
            assert!(h.authoritative_snapshot().await? == before);
            Ok(())
        })
    })
    .await
}
