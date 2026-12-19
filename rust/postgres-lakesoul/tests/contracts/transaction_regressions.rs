// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Regression tests for transaction-block defects found in the PR #1510
//! review: the idle-in-transaction timeout, read-only blocks and
//! `SET SESSION CHARACTERISTICS`. Each asserts PostgreSQL's behavior.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::session_contract::common;
use crate::support::{self, Harness};

/// The first column of the first row a simple query returns.
async fn first_value(client: &Client, sql: &str) -> Result<Option<String>> {
    let messages = client
        .simple_query(sql)
        .await
        .with_context(|| sql.to_string())?;
    Ok(messages.into_iter().find_map(|message| match message {
        SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
        _ => None,
    }))
}

async fn insert_row(lake: &Client, id: i64) -> Result<u64, tokio_postgres::Error> {
    lake.execute(
        "INSERT INTO pk_items (id, val, label) VALUES ($1, 1, 'regression')",
        &[&id],
    )
    .await
}

/// The idle timer runs only while the server waits for the client. A
/// statement that runs longer than the timeout, followed at once by `COMMIT`,
/// is never idle: PostgreSQL commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_timeout_does_not_count_statement_run_time() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(idle_timeout_does_not_count_statement_run_time_case(h))
    })
    .await
}

async fn idle_timeout_does_not_count_statement_run_time_case(h: &Harness) -> Result<()> {
    const TIMEOUT: Duration = Duration::from_millis(300);
    let lake = h.connect_lake().await?;
    lake.simple_query("SET idle_in_transaction_session_timeout = '300ms'")
        .await
        .context("enable the idle timeout")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let started = Instant::now();
    lake.simple_query("SELECT count(*) FROM generate_series(1, 4000000000)")
        .await
        .context("the busy statement")?;
    let busy = started.elapsed();
    ensure!(
        busy > TIMEOUT * 2,
        "the busy statement must outlast the timeout to prove anything; it ran {busy:?}"
    );
    lake.batch_execute("COMMIT").await.with_context(|| {
        format!("COMMIT right after a {busy:?} statement is not idle")
    })?;

    // Idle time is still measured: a real pause after the statement expires
    // the block.
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SELECT 1").await.context("SELECT")?;
    tokio::time::sleep(TIMEOUT * 2).await;
    let error = lake
        .simple_query("SELECT 1")
        .await
        .err()
        .context("a pause longer than the timeout expires the block")?;
    common::ensure_sqlstate(&error, "25P03", "idle after a statement")
}

/// A timeout given at connection startup (libpq `options`) is shown by `SHOW`
/// and enforced; `SET ... = 0` turns it off and `SET ... TO DEFAULT` returns
/// to it, as in PostgreSQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_idle_timeout_is_enforced() -> Result<()> {
    support::run_suite(|h| Box::pin(startup_idle_timeout_is_enforced_case(h))).await
}

async fn startup_idle_timeout_is_enforced_case(h: &Harness) -> Result<()> {
    let mut config = h.lake_config_as(&h.lake_namespace, support::LAKE_USER, None);
    config.options("-c idle_in_transaction_session_timeout=100");
    let lake = h
        .connect_attempt(&config)
        .await?
        .context("connect with a startup idle timeout")?;
    let show = "SHOW idle_in_transaction_session_timeout";
    let shown = first_value(&lake, show).await?;
    ensure!(
        shown.as_deref() == Some("100ms"),
        "SHOW reports the startup value, got {shown:?}"
    );

    // `0` is an explicit value: it disables the startup timeout.
    lake.simple_query("SET idle_in_transaction_session_timeout = 0")
        .await
        .context("SET 0")?;
    let shown = first_value(&lake, show).await?;
    ensure!(
        shown.as_deref() == Some("0"),
        "SHOW after SET 0, got {shown:?}"
    );
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SELECT 1").await.context("SELECT")?;
    tokio::time::sleep(Duration::from_millis(400)).await;
    lake.simple_query("SELECT 1")
        .await
        .context("SET 0 overrides the startup timeout")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    // `DEFAULT` goes back to the startup value, which is enforced.
    lake.simple_query("SET idle_in_transaction_session_timeout TO DEFAULT")
        .await
        .context("SET TO DEFAULT")?;
    let shown = first_value(&lake, show).await?;
    ensure!(
        shown.as_deref() == Some("100ms"),
        "SHOW after SET TO DEFAULT, got {shown:?}"
    );
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SELECT 1")
        .await
        .context("SELECT in the block")?;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let error = lake
        .simple_query("SELECT 1")
        .await
        .err()
        .context("the block idled past the startup timeout")?;
    common::ensure_sqlstate(&error, "25P03", "startup idle timeout")?;

    // An invalid startup value refuses the connection, as in PostgreSQL.
    let mut config = h.lake_config_as(&h.lake_namespace, support::LAKE_USER, None);
    config.options("-c idle_in_transaction_session_timeout=soon");
    let error = h
        .connect_attempt(&config)
        .await?
        .err()
        .context("an invalid startup timeout refuses the connection")?;
    common::ensure_sqlstate(&error, "22023", "invalid startup timeout")
}

/// Values are validated as PostgreSQL validates an `int` millisecond GUC, by
/// `SET` and `set_config` alike, and `SHOW` uses PostgreSQL's display form.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_timeout_values_are_validated() -> Result<()> {
    support::run_suite(|h| Box::pin(idle_timeout_values_are_validated_case(h))).await
}

async fn idle_timeout_values_are_validated_case(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    for (value, why) in [
        ("'100d'", "100d exceeds INT_MAX milliseconds"),
        ("'5S'", "units are case-sensitive"),
    ] {
        let error = lake
            .simple_query(&format!(
                "SET idle_in_transaction_session_timeout = {value}"
            ))
            .await
            .err()
            .with_context(|| why.to_string())?;
        common::ensure_sqlstate(&error, "22023", why)?;
    }
    let error = lake
        .simple_query(
            "SELECT set_config('idle_in_transaction_session_timeout', 'abc', false)",
        )
        .await
        .err()
        .context("set_config validates the value like SET")?;
    common::ensure_sqlstate(&error, "22023", "set_config invalid value")?;

    lake.simple_query("SET idle_in_transaction_session_timeout = 5000")
        .await
        .context("SET 5000")?;
    let shown = first_value(&lake, "SHOW idle_in_transaction_session_timeout").await?;
    ensure!(
        shown.as_deref() == Some("5s"),
        "SHOW after SET 5000, got {shown:?}"
    );
    let written = first_value(
        &lake,
        "SELECT set_config('idle_in_transaction_session_timeout', '120000', false)",
    )
    .await?;
    ensure!(
        written.as_deref() == Some("2min"),
        "set_config returns the display form, got {written:?}"
    );
    Ok(())
}

/// `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` sets the default
/// for later transactions and leaves the current block read-write, the same
/// default `SET default_transaction_read_only` sets. `BEGIN READ WRITE`
/// overrides it, and `RESET` restores read-write blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_characteristics_set_the_default_access_mode() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(session_characteristics_set_the_default_access_mode_case(h))
    })
    .await
}

async fn session_characteristics_set_the_default_access_mode_case(
    h: &Harness,
) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        .await
        .context("SET SESSION CHARACTERISTICS inside a block")?;
    insert_row(&lake, 7201)
        .await
        .context("the current block stays read-write")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    // Like any setting, ROLLBACK undoes it, as in PostgreSQL.
    let shown = first_value(&lake, "SHOW default_transaction_read_only").await?;
    ensure!(
        shown.as_deref() == Some("off"),
        "SHOW default_transaction_read_only after ROLLBACK, got {shown:?}"
    );
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.simple_query("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        .await
        .context("SET SESSION CHARACTERISTICS inside a block")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    let shown = first_value(&lake, "SHOW default_transaction_read_only").await?;
    ensure!(
        shown.as_deref() == Some("on"),
        "SHOW default_transaction_read_only after COMMIT, got {shown:?}"
    );

    lake.batch_execute("BEGIN")
        .await
        .context("BEGIN the next block")?;
    let error = insert_row(&lake, 7202)
        .await
        .err()
        .context("the next block starts read-only")?;
    common::ensure_sqlstate(&error, "25006", "write in the next block")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    lake.batch_execute("BEGIN READ WRITE")
        .await
        .context("BEGIN READ WRITE")?;
    insert_row(&lake, 7203)
        .await
        .context("BEGIN READ WRITE overrides the default")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    lake.simple_query("RESET default_transaction_read_only")
        .await
        .context("RESET default_transaction_read_only")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    insert_row(&lake, 7204)
        .await
        .context("RESET restores read-write blocks")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    // The GUC spelling sets the same default.
    lake.simple_query("SET default_transaction_read_only = on")
        .await
        .context("SET default_transaction_read_only")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let error = insert_row(&lake, 7205)
        .await
        .err()
        .context("default_transaction_read_only = on makes blocks read-only")?;
    common::ensure_sqlstate(&error, "25006", "write under the GUC default")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    Ok(())
}

/// Catalog changes are refused in a read-only block with `25006`, and
/// nothing is published: `COMMENT ON`, and the write inside `EXPLAIN ANALYZE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_block_refuses_catalog_writes() -> Result<()> {
    support::run_suite(|h| Box::pin(read_only_block_refuses_catalog_writes_case(h))).await
}

async fn read_only_block_refuses_catalog_writes_case(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    let description = "SELECT obj_description('pk_items'::regclass, 'pg_class')";
    let before = first_value(&lake, description).await?;
    lake.batch_execute("BEGIN READ ONLY")
        .await
        .context("BEGIN READ ONLY")?;
    let result = lake
        .simple_query("COMMENT ON TABLE pk_items IS 'read-only bypass'")
        .await;
    // Close the block either way so a wrongly accepted comment is published
    // and the assertion below can see it.
    let _ = lake.batch_execute("COMMIT").await;
    let after = first_value(&lake, description).await?;
    ensure!(
        after == before,
        "the read-only block published a comment: {before:?} -> {after:?}"
    );
    let error = result.err().context("COMMENT ON in a read-only block")?;
    common::ensure_sqlstate(&error, "25006", "COMMENT ON in a read-only block")?;

    lake.batch_execute("BEGIN READ ONLY")
        .await
        .context("BEGIN READ ONLY")?;
    let error = lake
        .simple_query(
            "EXPLAIN ANALYZE INSERT INTO pk_items (id, val, label) VALUES (7206, 1, 'x')",
        )
        .await
        .err()
        .context("EXPLAIN ANALYZE runs its INSERT")?;
    common::ensure_sqlstate(&error, "25006", "EXPLAIN ANALYZE INSERT")?;
    let message = error
        .as_db_error()
        .map(|db| db.message().to_string())
        .unwrap_or_default();
    ensure!(
        message.contains("cannot execute INSERT in a read-only transaction"),
        "PostgreSQL names the inner command: {message}"
    );
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    Ok(())
}

/// `ROLLBACK TO SAVEPOINT` undoes a `SET TRANSACTION READ ONLY` made after the
/// savepoint, as PostgreSQL restores `transaction_read_only` with the
/// subtransaction; and a subtransaction cannot make a read-only block
/// writable (`25001`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn savepoints_keep_the_access_mode() -> Result<()> {
    support::run_suite(|h| Box::pin(savepoints_keep_the_access_mode_case(h))).await
}

async fn savepoints_keep_the_access_mode_case(h: &Harness) -> Result<()> {
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.batch_execute("SAVEPOINT s")
        .await
        .context("SAVEPOINT")?;
    lake.batch_execute("SET TRANSACTION READ ONLY")
        .await
        .context("SET TRANSACTION READ ONLY")?;
    lake.batch_execute("ROLLBACK TO SAVEPOINT s")
        .await
        .context("ROLLBACK TO SAVEPOINT")?;
    insert_row(&lake, 7207)
        .await
        .context("the block is read-write again after ROLLBACK TO")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    lake.batch_execute("BEGIN READ ONLY")
        .await
        .context("BEGIN READ ONLY")?;
    lake.batch_execute("SAVEPOINT s")
        .await
        .context("SAVEPOINT")?;
    let error = lake
        .simple_query("SET TRANSACTION READ WRITE")
        .await
        .err()
        .context("a subtransaction cannot make a read-only block writable")?;
    common::ensure_sqlstate(&error, "25001", "READ WRITE inside a savepoint")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    Ok(())
}
