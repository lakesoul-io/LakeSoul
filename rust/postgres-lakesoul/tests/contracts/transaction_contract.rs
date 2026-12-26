// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Transaction-block contracts against the real server.
//!
//! The harness starts a fresh `postgres-lakesoul` child next to a PostgreSQL
//! reference schema. These cases cover what the block itself owes a client
//! before any write is staged: which statements it answers, which it refuses
//! with which SQLSTATE, and how a failed block ends.

use crate::session_contract::common;
#[allow(dead_code)] // this target uses only the fixtures and `run_suite`
use crate::support;

use anyhow::{Context, Result};

use crate::support::{Harness, IdentityRows, Outcome, Writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_block_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            nested_begin_keeps_one_block(h).await?;
            savepoints_are_transactional(h).await?;
            savepoint_recovers_a_failed_block(h).await?;
            create_table_is_staged(h).await?;
            create_table_rolls_back(h).await?;
            alter_table_is_staged(h).await?;
            drop_table_rolls_back(h).await?;
            drop_table_commits(h).await?;
            create_and_drop_is_a_noop(h).await?;
            drop_then_create_replaces_the_table(h).await?;
            insert_then_alter_commits(h).await?;
            concurrent_create_conflicts(h).await?;
            discard_all_cannot_run_inside_a_block(h).await?;
            set_transaction_after_a_write_is_refused(h).await?;
            idle_in_transaction_session_timeout_expires_the_block(h).await?;
            read_only_block_refuses_writes(h).await?;
            non_staged_statements_are_refused_in_a_block(h).await?;
            connection_drop_cleans_staged_writes(h).await?;
            commit_ends_a_failed_block(h).await?;
            extended_protocol_commit(h).await?;
            staged_insert_is_invisible_until_commit(h).await?;
            rollback_discards_a_staged_insert(h).await?;
            a_block_reads_its_own_writes(h).await?;
            a_duplicate_of_a_staged_key_is_refused(h).await?;
            an_update_inside_a_block_is_staged(h).await?;
            a_write_batch_inside_a_block_is_staged(h).await?;
            an_empty_write_does_not_block_the_commit(h).await?;
            // Two connections of one coordinator, then a losing block on an
            // independent coordinator with its own metadata client.
            let local = h.connect_lake().await?;
            a_lost_commit_race_is_a_serialization_failure(h, &local, [7105, 7106])
                .await?;
            let peer = h.connect_peer_coordinator().await?;
            a_lost_commit_race_is_a_serialization_failure(h, &peer, [7107, 7108]).await?;
            a_peer_commit_between_statements_is_a_serialization_failure(h).await?;
            implicit_batch_is_one_transaction(h).await?;
            Ok(())
        })
    })
    .await
}

/// `BEGIN` inside a block is a warning, not a second transaction: the block
/// stays healthy and a read still runs.
async fn nested_begin_keeps_one_block(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("BEGIN")
        .await
        .context("a nested BEGIN is answered, not refused")?;
    lake.simple_query("SELECT 1")
        .await
        .context("the block is still healthy after a nested BEGIN")?;
    lake.simple_query("ROLLBACK").await.context("ROLLBACK")?;
    eprintln!("sql-compat case=nested-begin contract=PG-equivalent outcome=ok");
    Ok(())
}

/// Savepoints stage and truncate data and table DDL independently.
async fn savepoints_are_transactional(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7401, 1, 'first')",
        &[],
    )
    .await
    .context("stage the first row")?;
    lake.simple_query("SAVEPOINT s")
        .await
        .context("SAVEPOINT")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7402, 2, 'second')",
        &[],
    )
    .await
    .context("stage the second row")?;
    lake.simple_query("CREATE TABLE sp_ddl (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("stage a table")?;
    lake.simple_query("ROLLBACK TO SAVEPOINT s")
        .await
        .context("ROLLBACK TO")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;

    let rows: i64 = h
        .lake
        .query_one(
            "SELECT count(*) FROM pk_items WHERE id IN (7401, 7402)",
            &[],
        )
        .await
        .context("count rows after savepoint commit")?
        .get(0);
    assert_eq!(rows, 1, "only the write before the savepoint committed");
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM sp_ddl", &[])
            .await
            .is_err(),
        "the table created after the savepoint was rolled back"
    );
    // A savepoint also restores catalog visibility after a staged DROP.
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SAVEPOINT s")
        .await
        .context("SAVEPOINT")?;
    lake.simple_query("DROP TABLE empty_items")
        .await
        .context("stage DROP TABLE")?;
    assert!(
        lake.query_one("SELECT count(*) FROM empty_items", &[])
            .await
            .is_err(),
        "the staged drop hides the table"
    );
    lake.simple_query("ROLLBACK TO SAVEPOINT s")
        .await
        .context("ROLLBACK TO")?;
    lake.query_one("SELECT count(*) FROM empty_items", &[])
        .await
        .context("ROLLBACK TO restores the dropped table")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    eprintln!("sql-compat case=savepoint-truncation outcome=ok");
    Ok(())
}

/// `DROP TABLE` at `COMMIT` removes the table for every connection.
async fn drop_table_commits(h: &Harness) -> Result<()> {
    h.lake
        .simple_query("CREATE TABLE tx_drop_commit (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("create the table to drop")?;
    h.lake
        .execute("INSERT INTO tx_drop_commit VALUES (1, 10)", &[])
        .await
        .context("insert the row to drop")?;
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("DROP TABLE tx_drop_commit")
        .await
        .context("DROP TABLE inside a block")?;
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM tx_drop_commit", &[])
            .await
            .is_ok(),
        "a peer still sees the table before COMMIT"
    );
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM tx_drop_commit", &[])
            .await
            .is_err(),
        "COMMIT removes the table for peers"
    );
    eprintln!("sql-compat case=drop-table-commit outcome=removed");
    Ok(())
}

/// `CREATE` followed by `DROP` in one block leaves neither table nor files.
async fn create_and_drop_is_a_noop(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("CREATE TABLE tx_noop (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("CREATE TABLE")?;
    lake.execute("INSERT INTO tx_noop VALUES (1, 10)", &[])
        .await
        .context("INSERT")?;
    lake.simple_query("DROP TABLE tx_noop")
        .await
        .context("DROP TABLE")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM tx_noop", &[])
            .await
            .is_err(),
        "the table created and dropped in the block does not exist"
    );
    eprintln!("sql-compat case=create-drop-noop outcome=ok");
    Ok(())
}

/// `DROP` then `CREATE` with the same name publishes a fresh empty table.
async fn drop_then_create_replaces_the_table(h: &Harness) -> Result<()> {
    h.lake
        .simple_query("CREATE TABLE tx_swap (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("create the original table")?;
    h.lake
        .execute("INSERT INTO tx_swap VALUES (1, 10)", &[])
        .await
        .context("insert the original row")?;
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("DROP TABLE tx_swap")
        .await
        .context("DROP TABLE")?;
    lake.simple_query("CREATE TABLE tx_swap (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("CREATE TABLE the replacement")?;
    lake.execute("INSERT INTO tx_swap VALUES (2, 20)", &[])
        .await
        .context("insert the replacement row")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    let rows: Vec<(i64, i64)> = h
        .lake
        .query("SELECT id, val FROM tx_swap ORDER BY id", &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(rows, vec![(2, 20)], "only the replacement table remains");
    eprintln!("sql-compat case=drop-create-swap outcome=replaced");
    Ok(())
}

/// A write before `ALTER TABLE` uses the final definition at `COMMIT`.
async fn insert_then_alter_commits(h: &Harness) -> Result<()> {
    h.lake
        .simple_query("CREATE TABLE tx_alter (id BIGINT PRIMARY KEY, label TEXT)")
        .await
        .context("create the table to alter")?;
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.execute("INSERT INTO tx_alter VALUES (1, 'old')", &[])
        .await
        .context("stage the row before ALTER")?;
    lake.simple_query("ALTER TABLE tx_alter ADD COLUMN extra TEXT")
        .await
        .context("ALTER TABLE after the write")?;
    lake.execute("INSERT INTO tx_alter VALUES (2, 'new', 'x')", &[])
        .await
        .context("stage the row after ALTER")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    let rows: Vec<(i64, Option<String>)> = h
        .lake
        .query("SELECT id, extra FROM tx_alter ORDER BY id", &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(rows, vec![(1, None), (2, Some("x".to_string()))]);
    eprintln!("sql-compat case=insert-alter outcome=committed");
    Ok(())
}

/// A concurrent creator wins; the loser's `COMMIT` is `40001` and publishes
/// neither the table nor its rows.
async fn concurrent_create_conflicts(h: &Harness) -> Result<()> {
    let first = h.connect_lake().await?;
    let second = h.connect_lake().await?;
    first.simple_query("BEGIN").await.context("BEGIN")?;
    second.simple_query("BEGIN").await.context("BEGIN")?;
    first
        .simple_query("CREATE TABLE tx_race (id BIGINT PRIMARY KEY)")
        .await
        .context("first CREATE")?;
    second
        .simple_query("CREATE TABLE tx_race (id BIGINT PRIMARY KEY)")
        .await
        .context("second CREATE")?;
    first.simple_query("COMMIT").await.context("first COMMIT")?;
    let error = second
        .simple_query("COMMIT")
        .await
        .err()
        .context("the second COMMIT must lose the create race")?;
    common::ensure_sqlstate(&error, "40001", "concurrent CREATE")?;
    let count: i64 = h
        .lake
        .query_one("SELECT count(*) FROM tx_race", &[])
        .await?
        .get(0);
    assert_eq!(count, 0, "the winning table is empty");
    // One name row, owned by the winner; the loser's id was never published.
    let names: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.table_name_id \
             WHERE table_namespace = $1 AND table_name = 'tx_race'",
            &[&h.lake_namespace],
        )
        .await?
        .get(0);
    assert_eq!(names, 1, "exactly one table owns the name");
    let winner = h.table_identity("tx_race").await?;
    let rows = h.identity_rows(&winner).await?;
    anyhow::ensure!(
        rows == IdentityRows::REGISTERED,
        "the winner owns exactly its own rows: {rows}"
    );
    eprintln!("sql-compat case=concurrent-create sqlstate=40001 outcome=ok");
    Ok(())
}

/// `ROLLBACK TO SAVEPOINT` recovers a block whose statement failed.
async fn savepoint_recovers_a_failed_block(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SAVEPOINT s")
        .await
        .context("SAVEPOINT")?;
    lake.simple_query("SELECT 1/0")
        .await
        .err()
        .context("the statement fails")?;
    common::ensure_sqlstate(
        &lake.simple_query("SELECT 1").await.unwrap_err(),
        "25P02",
        "failed block",
    )?;
    lake.simple_query("ROLLBACK TO SAVEPOINT s")
        .await
        .context("ROLLBACK TO recovers")?;
    lake.simple_query("SELECT 1")
        .await
        .context("the block is usable again")?;
    lake.simple_query("ROLLBACK").await.context("ROLLBACK")?;
    eprintln!("sql-compat case=savepoint-recovery outcome=ok");
    Ok(())
}

/// `CREATE TABLE` and its rows become visible only at `COMMIT`.
async fn create_table_is_staged(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    // Extended protocol, like JDBC/Flyway.
    lake.execute(
        "CREATE TABLE tx_created (id BIGINT PRIMARY KEY, val BIGINT)",
        &[],
    )
    .await
    .context("CREATE TABLE inside a block")?;
    let catalog_rows: i64 = lake
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'tx_created'",
            &[],
        )
        .await
        .context("the pending table is visible in pg_class")?
        .get(0);
    assert_eq!(catalog_rows, 1);
    let empty: i64 = lake
        .query_one("SELECT count(*) FROM tx_created", &[])
        .await
        .context("the pending table is readable before any write")?
        .get(0);
    assert_eq!(empty, 0);
    lake.simple_query("ALTER TABLE tx_created ADD COLUMN extra TEXT")
        .await
        .context("ALTER the pending table")?;
    lake.execute("INSERT INTO tx_created VALUES (1, 10, 'x')", &[])
        .await
        .context("INSERT into the pending table")?;
    let staged: i64 = lake
        .query_one("SELECT count(*) FROM tx_created", &[])
        .await
        .context("the block reads its staged row in the pending table")?
        .get(0);
    assert_eq!(staged, 1);
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM tx_created", &[])
            .await
            .is_err(),
        "a peer does not see the pending table"
    );
    lake.execute("COMMIT", &[]).await.context("COMMIT")?;
    let extra: String = h
        .lake
        .query_one("SELECT extra FROM tx_created", &[])
        .await
        .context("read the pending table after commit")?
        .get(0);
    assert_eq!(extra, "x", "COMMIT publishes the table and its rows");
    eprintln!("sql-compat case=create-table-staged outcome=committed");
    Ok(())
}

/// `ROLLBACK` removes a staged table and its files.
async fn create_table_rolls_back(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("CREATE TABLE tx_rolled_back (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("CREATE TABLE inside a block")?;
    lake.execute("INSERT INTO tx_rolled_back VALUES (1, 10)", &[])
        .await
        .context("INSERT into the pending table")?;
    lake.simple_query("ROLLBACK").await.context("ROLLBACK")?;
    assert!(
        h.lake
            .query_one("SELECT count(*) FROM tx_rolled_back", &[])
            .await
            .is_err(),
        "the rolled-back table does not exist"
    );
    eprintln!("sql-compat case=create-table-rollback outcome=gone");
    Ok(())
}

/// `ALTER TABLE` changes the pending definition later statements and the
/// committed metadata see.
async fn alter_table_is_staged(h: &Harness) -> Result<()> {
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7410, 10, 'old')",
            &[],
        )
        .await
        .context("publish the row to alter")?;
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.execute("ALTER TABLE pk_items ADD COLUMN extra TEXT", &[])
        .await
        .context("ALTER TABLE inside a block")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label, extra) VALUES (7411, 11, 'new', 'x')",
        &[],
    )
    .await
    .context("INSERT using the pending column")?;
    lake.simple_query("COMMIT").await.context("COMMIT")?;
    let extra: String = h
        .lake
        .query_one("SELECT extra FROM pk_items WHERE id = 7411", &[])
        .await
        .context("read the pending column after commit")?
        .get(0);
    assert_eq!(extra, "x");
    let old: Option<String> = h
        .lake
        .query_one("SELECT extra FROM pk_items WHERE id = 7410", &[])
        .await
        .context("read the old row after alter commit")?
        .get(0);
    assert_eq!(old, None, "old rows read the new column as NULL");
    eprintln!("sql-compat case=alter-table-staged outcome=committed");
    Ok(())
}

/// `DROP TABLE` is only applied at `COMMIT`.
async fn drop_table_rolls_back(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    lake.simple_query("DROP TABLE empty_items")
        .await
        .context("DROP TABLE inside a block")?;
    assert!(
        lake.query_one("SELECT count(*) FROM empty_items", &[])
            .await
            .is_err(),
        "the dropped table is hidden inside the block"
    );
    lake.simple_query("ROLLBACK").await.context("ROLLBACK")?;
    lake.query_one("SELECT count(*) FROM empty_items", &[])
        .await
        .context("ROLLBACK restores the table")?;
    eprintln!("sql-compat case=drop-table-rollback outcome=restored");
    Ok(())
}

/// `DISCARD ALL` runs outside a block and is refused - `25001` - inside one.
async fn discard_all_cannot_run_inside_a_block(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("DISCARD ALL")
        .await
        .context("DISCARD ALL outside a block")?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    let error = lake
        .simple_query("DISCARD ALL")
        .await
        .err()
        .context("DISCARD ALL cannot run inside a block")?;
    common::ensure_sqlstate(&error, "25001", "DISCARD ALL inside a block")?;
    lake.simple_query("ROLLBACK").await.context("ROLLBACK")?;
    lake.simple_query("DISCARD ALL")
        .await
        .context("DISCARD ALL runs again after the block")?;
    eprintln!("sql-compat case=discard-all-in-block sqlstate=25001 outcome=ok");
    Ok(())
}

/// `SET TRANSACTION ISOLATION LEVEL` after the block staged a write is
/// PostgreSQL's `25001`: the GUC's assign hook refuses a *changing* level once
/// a snapshot exists, and the message still says "before any query".
/// Assigning the block's current level stays a no-op, as in PostgreSQL.
async fn set_transaction_after_a_write_is_refused(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7109, 9, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    let error = lake
        .simple_query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .err()
        .context("the level cannot change after a write")?;
    common::ensure_sqlstate(&error, "25001", "SET TRANSACTION after a write")?;
    let failed = lake
        .simple_query("SELECT 1")
        .await
        .err()
        .context("the error fails the block")?;
    common::ensure_sqlstate(&failed, "25P02", "failed block")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    // The extended protocol rejects it at Parse, as the isolation guard does
    // for the no-block case.
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7110, 10, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    let error = lake
        .prepare("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .await
        .err()
        .context("Parse refuses the level change after a write")?;
    common::ensure_sqlstate(&error, "25001", "extended Parse after a write")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    // Assigning the block's current level is a no-op in PostgreSQL, not a
    // failed statement: the row still commits.
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7111, 11, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    lake.simple_query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .context("assigning the current level is allowed after a write")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7111", &[])
        .await?
        .get(0);
    assert_eq!(visible, 1, "COMMIT publishes the row after the no-op SET");
    eprintln!("sql-compat case=set-transaction-after-write sqlstate=25001 noop-level=ok");
    Ok(())
}

/// `idle_in_transaction_session_timeout` is enforced lazily at the next
/// statement boundary: the idle block is discarded and that statement is
/// `FATAL 25P03`, which closes the connection.
async fn idle_in_transaction_session_timeout_expires_the_block(
    h: &Harness,
) -> Result<()> {
    let before = h.authoritative_snapshot().await?;
    let lake = h.connect_lake().await?;
    // Invalid durations are refused with PostgreSQL's invalid_parameter_value.
    let error = lake
        .simple_query("SET idle_in_transaction_session_timeout = 'soon'")
        .await
        .err()
        .context("an invalid duration is refused")?;
    common::ensure_sqlstate(&error, "22023", "invalid idle timeout")?;

    // 0 disables the timeout: a pause inside a block is harmless.
    lake.simple_query("SET idle_in_transaction_session_timeout = 0")
        .await
        .context("disabling the timeout")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7112, 12, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    lake.simple_query("SELECT 1")
        .await
        .context("with the timeout off the block stays")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    lake.simple_query("SET idle_in_transaction_session_timeout = '100ms'")
        .await
        .context("enabling the timeout")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7113, 13, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let error = lake
        .simple_query("SELECT 1")
        .await
        .err()
        .context("the idle block is expired at the next statement")?;
    common::ensure_sqlstate(&error, "25P03", "idle-in-transaction timeout")?;
    assert!(
        lake.simple_query("SELECT 1").await.is_err(),
        "a FATAL error closes the connection"
    );
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7113", &[])
        .await?
        .get(0);
    assert_eq!(visible, 0, "the expired block published nothing");
    assert_eq!(
        h.authoritative_snapshot().await?,
        before,
        "the expired block left no metadata or files"
    );
    eprintln!(
        "sql-compat case=idle-in-transaction-timeout sqlstate=25P03 outcome=expired"
    );
    Ok(())
}

/// A read-only block refuses writes with PostgreSQL's `25006`, whether it was
/// opened by `BEGIN READ ONLY` or set by `SET TRANSACTION READ ONLY`.
async fn read_only_block_refuses_writes(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    for (write, tag) in [
        (
            "INSERT INTO pk_items (id, val, label) VALUES (7114, 14, 'ro')",
            "INSERT",
        ),
        ("UPDATE pk_items SET val = 1 WHERE id = 7114", "UPDATE"),
        ("DELETE FROM pk_items WHERE id = 7114", "DELETE"),
        ("TRUNCATE TABLE pk_items", "TRUNCATE TABLE"),
        ("CREATE TABLE ro_denied (id INTEGER)", "CREATE TABLE"),
        ("DROP TABLE pk_items", "DROP TABLE"),
    ] {
        lake.batch_execute("BEGIN READ ONLY")
            .await
            .context("BEGIN READ ONLY")?;
        let error = lake
            .simple_query(write)
            .await
            .err()
            .with_context(|| format!("a read-only block refuses {write}"))?;
        common::ensure_sqlstate(&error, "25006", tag)?;
        let message = error
            .as_db_error()
            .map(|db| db.message().to_string())
            .unwrap_or_default();
        assert!(
            message.contains(&format!("cannot execute {tag} in a read-only transaction")),
            "{message}"
        );
        // The rejected statement fails the block like any other error.
        let failed = lake
            .simple_query("SELECT 1")
            .await
            .err()
            .context("the read-only rejection fails the block")?;
        common::ensure_sqlstate(&failed, "25P02", "failed block")?;
        lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    }

    // A block opened read-write becomes read-only, and later writes are
    // refused; the row staged before `SET TRANSACTION READ ONLY` stays
    // unpublished because the failed block is rolled back.
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7115, 15, 'ro')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    lake.batch_execute("SET TRANSACTION READ ONLY")
        .await
        .context("SET TRANSACTION READ ONLY")?;
    let error = lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7116, 16, 'ro')",
            &[],
        )
        .await
        .err()
        .context("a write after SET TRANSACTION READ ONLY is refused")?;
    common::ensure_sqlstate(&error, "25006", "write after read-only")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    // Reads still run in a read-only block.
    lake.batch_execute("BEGIN READ ONLY")
        .await
        .context("BEGIN READ ONLY")?;
    lake.simple_query("SELECT count(*) FROM pk_items")
        .await
        .context("a read-only block reads")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;

    // Switching back to read-write before any statement is allowed, as in
    // PostgreSQL.
    lake.batch_execute("BEGIN READ ONLY")
        .await
        .context("BEGIN READ ONLY")?;
    lake.batch_execute("SET TRANSACTION READ WRITE")
        .await
        .context("SET TRANSACTION READ WRITE")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7117, 17, 'rw')",
        &[],
    )
    .await
    .context("a write after switching to read-write is accepted")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7117", &[])
        .await?
        .get(0);
    assert_eq!(visible, 1, "COMMIT publishes the read-write row");
    eprintln!("sql-compat case=read-only-block sqlstate=25006 outcome=refused");
    Ok(())
}

/// Statements whose metadata LakeSoul does not stage stay refused inside a
/// block with `0A000` (`TRUNCATE`, `CREATE INDEX`), instead of publishing in a
/// block that may still roll back.
async fn non_staged_statements_are_refused_in_a_block(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    for (statement, tag) in [
        ("TRUNCATE TABLE pk_items", "TRUNCATE"),
        (
            "CREATE INDEX ro_refused_idx ON pk_items (val)",
            "CREATE INDEX",
        ),
    ] {
        lake.batch_execute("BEGIN").await.context("BEGIN")?;
        let error = lake
            .simple_query(statement)
            .await
            .err()
            .with_context(|| format!("{statement} is refused inside a block"))?;
        common::ensure_sqlstate(&error, "0A000", tag)?;
        lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    }
    eprintln!("sql-compat case=block-refusals sqlstate=0A000 outcome=refused");
    Ok(())
}

/// A connection that disappears with an open block has its staged files and
/// metadata removed by the server's connection-drop path.
async fn connection_drop_cleans_staged_writes(h: &Harness) -> Result<()> {
    let before = h.authoritative_snapshot().await?;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7118, 18, 'drop')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    // Dropping the client closes its socket; the server's `Drop for
    // ConnectionSession` hands the staged files to a deletion task.
    drop(lake);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if h.authoritative_snapshot().await? == before {
            break;
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "the dropped connection left staged writes behind"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7118", &[])
        .await?
        .get(0);
    assert_eq!(visible, 0, "a dropped block publishes nothing");
    eprintln!("sql-compat case=connection-drop-cleanup outcome=discarded");
    Ok(())
}

/// The server's `--max-staged-files-per-transaction` refuses a block's second
/// staged file with `54000` and keeps the first.''
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_file_limit_contract() -> Result<()> {
    support::run_staged_limit_suite(Some(1), None, |h| {
        Box::pin(async move {
            let before = h.authoritative_snapshot().await?;
            let lake = h.connect_lake().await?;
            lake.batch_execute("BEGIN").await.context("BEGIN")?;
            lake.execute(
                "INSERT INTO pk_items (id, val, label) VALUES (7120, 20, 'limit')",
                &[],
            )
            .await
            .context("the first staged file fits the limit")?;
            let error = lake
                .execute(
                    "INSERT INTO pk_items (id, val, label) VALUES (7121, 21, 'limit')",
                    &[],
                )
                .await
                .err()
                .context("the second staged file exceeds the limit")?;
            common::ensure_sqlstate(&error, "54000", "staged file limit")?;
            lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
            assert_eq!(
                h.authoritative_snapshot().await?,
                before,
                "ROLLBACK discards the accepted write and its files"
            );
            eprintln!("sql-compat case=staged-file-limit sqlstate=54000 outcome=refused");
            Ok(())
        })
    })
    .await
}

/// The server's `--max-staged-bytes-per-transaction` refuses a single write
/// that would exceed the byte bound with `54000`.''
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_byte_limit_contract() -> Result<()> {
    support::run_staged_limit_suite(None, Some(1), |h| {
        Box::pin(async move {
            let before = h.authoritative_snapshot().await?;
            let lake = h.connect_lake().await?;
            lake.batch_execute("BEGIN").await.context("BEGIN")?;
            let error = lake
                .execute(
                    "INSERT INTO pk_items (id, val, label) VALUES (7122, 22, 'limit')",
                    &[],
                )
                .await
                .err()
                .context("the file exceeds the byte bound")?;
            common::ensure_sqlstate(&error, "54000", "staged byte limit")?;
            lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
            assert_eq!(
                h.authoritative_snapshot().await?,
                before,
                "a refused write leaves nothing behind"
            );
            eprintln!("sql-compat case=staged-byte-limit sqlstate=54000 outcome=refused");
            Ok(())
        })
    })
    .await
}

/// `COMMIT` in a failed block does not fail: it ends the transaction, and the
/// connection is usable afterwards.
async fn commit_ends_a_failed_block(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.simple_query("BEGIN").await.context("BEGIN")?;
    // The SQLSTATE of a DataFusion planning error is the front end's own
    // mapping (not this step's subject): what matters here is that the
    // statement fails and fails the block.
    lake.simple_query("SELECT * FROM missing_table_xyz")
        .await
        .err()
        .context("a missing table fails the statement")?;
    let aborted = lake
        .simple_query("SELECT 1")
        .await
        .err()
        .context("the block is failed")?;
    common::ensure_sqlstate(&aborted, "25P02", "failed block")?;
    lake.simple_query("COMMIT")
        .await
        .context("COMMIT in a failed block ends it")?;
    lake.simple_query("SELECT 1")
        .await
        .context("the connection is idle after the failed block")?;
    eprintln!("sql-compat case=commit-failed-block outcome=ended-and-usable");
    Ok(())
}

/// `BEGIN`/`COMMIT` through the extended protocol (what drivers use): the
/// `COMMIT` publishes at `Execute` and the connection is idle afterwards.
async fn extended_protocol_commit(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.execute("BEGIN", &[])
        .await
        .context("BEGIN via the extended protocol")?;
    lake.query("SELECT 1", &[])
        .await
        .context("a read runs inside the block")?;
    lake.execute("COMMIT", &[])
        .await
        .context("COMMIT via the extended protocol")?;
    lake.query("SELECT 1", &[])
        .await
        .context("the connection is idle after COMMIT")?;
    eprintln!("sql-compat case=extended-commit outcome=committed");
    Ok(())
}

/// A write inside a block is staged: nothing is published before `COMMIT`, and
/// the committed row is visible to a peer afterwards.
async fn staged_insert_is_invisible_until_commit(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7101, 7, 'tx')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7101", &[])
        .await?
        .get(0);
    assert_eq!(visible, 0, "a peer does not see the staged row");
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7101", &[])
        .await?
        .get(0);
    assert_eq!(visible, 1, "COMMIT publishes the staged row");
    eprintln!("sql-compat case=staged-insert outcome=visible-after-commit");
    Ok(())
}

/// `ROLLBACK` leaves neither rows nor metadata behind.
async fn rollback_discards_a_staged_insert(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    let before = h.authoritative_snapshot().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7102, 8, 'gone')",
        &[],
    )
    .await
    .context("INSERT inside a block is staged")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    assert_eq!(
        h.authoritative_snapshot().await?,
        before,
        "ROLLBACK leaves no metadata behind"
    );
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7102", &[])
        .await?
        .get(0);
    assert_eq!(visible, 0, "the rolled-back row was never published");
    eprintln!("sql-compat case=staged-insert-rollback outcome=discarded");
    Ok(())
}

/// A block reads its own writes, and a second statement may write the same
/// partition: its key scan sees what the earlier statement staged.
async fn a_block_reads_its_own_writes(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7201, 1, 'first')",
        &[],
    )
    .await
    .context("the first statement stages")?;
    let inside: i64 = lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7201", &[])
        .await?
        .get(0);
    assert_eq!(inside, 1, "the block reads the row it just staged");
    // Same partition, another statement: allowed now that the first write is
    // visible to its validation.
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7202, 2, 'second')",
        &[],
    )
    .await
    .context("a second statement may write the same partition")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let published: i64 = h
        .lake
        .query_one(
            "SELECT count(*) FROM pk_items WHERE id IN (7201, 7202)",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(published, 2, "both statements of the block published");
    eprintln!("sql-compat case=read-your-writes outcome=both-published");
    Ok(())
}

/// The key scan of a later statement sees the block's staged files, so a
/// duplicate of a staged key is refused with `23505` instead of publishing two
/// versions of the same key.
async fn a_duplicate_of_a_staged_key_is_refused(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7203, 3, 'original')",
        &[],
    )
    .await
    .context("the first statement stages")?;
    let error = lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7203, 3, 'duplicate')",
            &[],
        )
        .await
        .err()
        .context("a duplicate of a staged key must be refused")?;
    common::ensure_sqlstate(&error, "23505", "duplicate of a staged key")?;
    // The failed statement aborts the block; COMMIT answers ROLLBACK.
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let published: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7203", &[])
        .await?
        .get(0);
    assert_eq!(published, 0, "neither statement published");
    eprintln!("sql-compat case=staged-key-duplicate sqlstate=23505 outcome=refused");
    Ok(())
}

/// `UPDATE` inside a block is staged like an insert: the block reads the new
/// value, a peer does not, and `COMMIT` publishes it.
async fn an_update_inside_a_block_is_staged(h: &Harness) -> Result<()> {
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7204, 10, 'old')",
            &[],
        )
        .await
        .context("publish the row to update")?;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let updated = lake
        .execute("UPDATE pk_items SET label = 'new' WHERE id = 7204", &[])
        .await
        .context("UPDATE inside a block is staged")?;
    assert_eq!(updated, 1, "the statement reports its row");
    let inside: String = lake
        .query_one("SELECT label FROM pk_items WHERE id = 7204", &[])
        .await?
        .get(0);
    assert_eq!(inside, "new", "the block reads its own update");
    let peer: String = h
        .lake
        .query_one("SELECT label FROM pk_items WHERE id = 7204", &[])
        .await?
        .get(0);
    assert_eq!(peer, "old", "a peer does not see the staged update");
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let published: String = h
        .lake
        .query_one("SELECT label FROM pk_items WHERE id = 7204", &[])
        .await?
        .get(0);
    assert_eq!(published, "new", "COMMIT publishes the update");
    eprintln!("sql-compat case=staged-update outcome=visible-after-commit");
    Ok(())
}

/// PostgreSQL's implicit batch transaction is what the no-block guard
/// protects; inside an explicit block the staged writes make the same message
/// atomic. dbt's snapshot merge sends its UPDATE and INSERT that way.
async fn a_write_batch_inside_a_block_is_staged(h: &Harness) -> Result<()> {
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7207, 10, 'old')",
            &[],
        )
        .await
        .context("publish the row to update")?;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.batch_execute(
        "UPDATE pk_items SET label = 'batched' WHERE id = 7207; \
         INSERT INTO items (id, val, label) VALUES (7206, 20, 'batched')",
    )
    .await
    .context("UPDATE + INSERT in one simple-query message inside a block")?;
    let inside: String = lake
        .query_one("SELECT label FROM pk_items WHERE id = 7207", &[])
        .await?
        .get(0);
    assert_eq!(inside, "batched", "the block reads its own update");
    let inserted: i64 = lake
        .query_one("SELECT count(*) FROM items WHERE id = 7206", &[])
        .await?
        .get(0);
    assert_eq!(inserted, 1, "the block reads its own insert");
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    let peer: String = h
        .lake
        .query_one("SELECT label FROM pk_items WHERE id = 7207", &[])
        .await?
        .get(0);
    assert_eq!(peer, "old", "ROLLBACK discards the batched update");
    let inserted: i64 = h
        .lake
        .query_one("SELECT count(*) FROM items WHERE id = 7206", &[])
        .await?
        .get(0);
    assert_eq!(inserted, 0, "ROLLBACK discards the batched insert");
    eprintln!("sql-compat case=write-batch-block outcome=rollback-discards-both");
    Ok(())
}

/// A statement that writes no rows stages nothing: the block still commits, and
/// nothing is published.
async fn an_empty_write_does_not_block_the_commit(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    let before = h.authoritative_snapshot().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let written = lake
        .execute(
            "INSERT INTO items (id, val, label) SELECT 1, 2, 'x' WHERE false",
            &[],
        )
        .await
        .context("an INSERT that writes no rows is accepted inside a block")?;
    assert_eq!(written, 0, "nothing was written");
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    assert_eq!(
        h.authoritative_snapshot().await?,
        before,
        "an empty write publishes nothing"
    );
    eprintln!("sql-compat case=empty-write-block outcome=commit-with-nothing-staged");
    Ok(())
}

/// Two blocks stage writes to the same partition; the first `COMMIT` wins and
/// the second loses the version race with `40001`, keeps nothing, and leaves
/// its connection usable. The second block runs on `second`, a connection
/// of the first block's coordinator or of an independent one.
async fn a_lost_commit_race_is_a_serialization_failure(
    h: &Harness,
    second: &tokio_postgres::Client,
    [winner_id, loser_id]: [i64; 2],
) -> Result<()> {
    let table = h.table_identity("pk_items").await?;
    let baseline = h.table_baseline(&table).await?;
    let first = h.connect_lake().await?;
    first
        .batch_execute("BEGIN")
        .await
        .context("BEGIN on the first block")?;
    second
        .batch_execute("BEGIN")
        .await
        .context("BEGIN on the second block")?;
    // Both blocks validate against the same partition version, so only the
    // first publication can succeed.
    first
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES ($1, 11, 'winner')",
            &[&winner_id],
        )
        .await
        .context("the first block stages its row")?;
    let winner_files = h.files_since(&baseline).await?;
    second
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES ($1, 12, 'loser')",
            &[&loser_id],
        )
        .await
        .context("the second block stages its row")?;
    // Both staged writes are already on disk, each block's file its own.
    let loser_files = h.new_files(&baseline, &winner_files).await?;
    assert_eq!(winner_files.len(), 1, "the winner staged exactly one file");
    assert_eq!(loser_files.len(), 1, "the loser staged exactly one file");

    first
        .batch_execute("COMMIT")
        .await
        .context("the first COMMIT publishes")?;

    let commit = second.batch_execute("COMMIT").await;
    let error = commit
        .as_ref()
        .err()
        .context("the second COMMIT must lose the partition version")?;
    common::ensure_sqlstate(error, "40001", "the losing COMMIT")?;
    // The winner's file is published; the losing COMMIT deleted its own.
    h.reconcile(
        &baseline,
        &[
            Writer::new("winner", Outcome::Committed, winner_files),
            Writer::new("loser", Outcome::of(&commit), loser_files),
        ],
    )
    .await?;
    let winner: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = $1", &[&winner_id])
        .await?
        .get(0);
    assert_eq!(winner, 1, "the winning block is published");
    let visible: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = $1", &[&loser_id])
        .await?
        .get(0);
    assert_eq!(visible, 0, "the losing block's row was never published");
    // The block is over: the connection is idle and runs the next statement.
    second
        .batch_execute("SELECT 1")
        .await
        .context("the losing connection is idle after the failed COMMIT")?;
    eprintln!("sql-compat case=commit-race sqlstate=40001 outcome=rolled-back-and-idle");
    Ok(())
}

/// A peer commit between two statements of a block is not silently
/// overwritten: the statements saw the same partition at different versions,
/// so `COMMIT` answers `40001` and publishes neither.
async fn a_peer_commit_between_statements_is_a_serialization_failure(
    h: &Harness,
) -> Result<()> {
    let table = h.table_identity("pk_items").await?;
    let baseline = h.table_baseline(&table).await?;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7301, 1, 'block')",
        &[],
    )
    .await
    .context("the block stages its first row")?;
    let mut block_files = h.files_since(&baseline).await?;
    // The peer publishes into the same (single-partition) table while the
    // block is open: the block's second statement now sees a newer version.
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7302, 2, 'peer')",
            &[],
        )
        .await
        .context("the peer publishes")?;
    let peer_files = h.new_files(&baseline, &block_files).await?;
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES (7303, 3, 'block')",
        &[],
    )
    .await
    .context("the block stages a second row")?;
    block_files.extend(
        h.files_since(&baseline)
            .await?
            .into_iter()
            .filter(|path| !peer_files.contains(path)),
    );
    let commit = lake.batch_execute("COMMIT").await;
    let error = commit
        .as_ref()
        .err()
        .context("the block must not publish over the peer's commit")?;
    common::ensure_sqlstate(error, "40001", "peer commit between statements")?;
    // Neither of the block's statements left a file; the peer's is published.
    h.reconcile(
        &baseline,
        &[
            Writer::new("block", Outcome::of(&commit), block_files),
            Writer::new("peer", Outcome::Committed, peer_files),
        ],
    )
    .await?;
    let peer_row: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7302", &[])
        .await?
        .get(0);
    assert_eq!(peer_row, 1, "the peer's row survives");
    let block_rows: i64 = h
        .lake
        .query_one(
            "SELECT count(*) FROM pk_items WHERE id IN (7301, 7303)",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(block_rows, 0, "the block published neither statement");
    eprintln!(
        "sql-compat case=peer-commit-between-statements sqlstate=40001 outcome=rolled-back"
    );
    Ok(())
}

#[path = "keyed_delete_contract.rs"]
mod keyed_delete_contract;

#[path = "keyed_delete_subqueries.rs"]
mod keyed_delete_subqueries;

#[path = "pipeline_transactions.rs"]
mod pipeline_transactions;

#[path = "transaction_regressions.rs"]
mod transaction_regressions;

/// A multi-statement simple-query message outside an explicit block is one
/// implicit transaction: successful writes commit together, and a later
/// failure discards an earlier successful statement (including its files and
/// settings changes) and leaves the connection idle.
async fn implicit_batch_is_one_transaction(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;

    lake.simple_query(
        "INSERT INTO pk_items (id, val, label) VALUES (7501, 1, 'batch-1'); \
         INSERT INTO pk_items (id, val, label) VALUES (7502, 2, 'batch-2')",
    )
    .await
    .context("two INSERT statements in one simple-query message")?;
    let peer = h.connect_lake().await?;
    let committed: i64 = peer
        .query_one(
            "SELECT count(*) FROM pk_items WHERE id IN (7501, 7502)",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(committed, 2, "the whole implicit batch commits together");

    let before_failure = h.authoritative_snapshot().await?;
    let error = lake
        .simple_query(
            "INSERT INTO pk_items (id, val, label) VALUES (7503, 3, 'rolled-back'); \
             SELECT 1 / 0",
        )
        .await
        .expect_err("the second statement fails the implicit batch");
    assert!(
        error.as_db_error().is_some(),
        "expected a server error from the failing batch, actual {error}"
    );
    let after_failure = h.authoritative_snapshot().await?;
    assert_eq!(
        before_failure, after_failure,
        "a failing implicit batch must discard the earlier statement's staged files"
    );
    let rolled_back: i64 = peer
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7503", &[])
        .await?
        .get(0);
    assert_eq!(
        rolled_back, 0,
        "an earlier successful statement of the failing batch must not be visible"
    );
    lake.simple_query("SELECT 1")
        .await
        .context("the connection is idle after a rolled-back implicit batch")?;

    // Settings changed in an implicit batch roll back with the data.
    let timeout_before: String = lake
        .query_one("SHOW statement_timeout", &[])
        .await?
        .try_get(0)?;
    let _ = lake
        .simple_query("SET statement_timeout = '5s'; SELECT 1 / 0")
        .await
        .expect_err("the failing statement aborts the implicit batch");
    let timeout_after: String = lake
        .query_one("SHOW statement_timeout", &[])
        .await?
        .try_get(0)?;
    assert_eq!(
        timeout_before, timeout_after,
        "an ordinary SET in a failing implicit batch must be rolled back"
    );

    // UPDATE and INSERT in one implicit batch commit together.
    lake.simple_query(
        "UPDATE pk_items SET label = 'batch-updated' WHERE id = 7501; \
         INSERT INTO pk_items (id, val, label) VALUES (7504, 4, 'batch-4')",
    )
    .await
    .context("UPDATE + INSERT in one simple-query message")?;
    let label: String = peer
        .query_one("SELECT label FROM pk_items WHERE id = 7501", &[])
        .await?
        .try_get(0)?;
    assert_eq!(label, "batch-updated");
    let inserted: i64 = peer
        .query_one("SELECT count(*) FROM pk_items WHERE id = 7504", &[])
        .await?
        .get(0);
    assert_eq!(inserted, 1);

    // The implicit block starts with `default_transaction_read_only`, like a
    // `BEGIN` without an access mode: its writes are refused with 25006 and
    // nothing is published.
    lake.simple_query("SET default_transaction_read_only = on")
        .await
        .context("SET default_transaction_read_only = on")?;
    let before_read_only = h.authoritative_snapshot().await?;
    let error = lake
        .simple_query(
            "INSERT INTO pk_items (id, val, label) VALUES (7505, 5, 'read-only-1'); \
             INSERT INTO pk_items (id, val, label) VALUES (7506, 6, 'read-only-2')",
        )
        .await
        .expect_err("a write batch under default_transaction_read_only = on");
    common::ensure_sqlstate(
        &error,
        "25006",
        "write batch in a read-only implicit block",
    )?;
    assert_eq!(
        before_read_only,
        h.authoritative_snapshot().await?,
        "a refused read-only implicit batch must not publish anything"
    );
    lake.simple_query("RESET default_transaction_read_only")
        .await
        .context("RESET default_transaction_read_only")?;
    let refused: i64 = peer
        .query_one(
            "SELECT count(*) FROM pk_items WHERE id IN (7505, 7506)",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(refused, 0);
    eprintln!("sql-compat case=implicit-batch outcome=atomic-commit-and-rollback");
    Ok(())
}
