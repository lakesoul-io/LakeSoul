// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The extended protocol's implicit transaction.
//!
//! PostgreSQL runs everything a client sends up to `Sync` in one transaction,
//! unless the client controls the transaction itself: the statements commit
//! together at `Sync`, and the first error rolls all of them back and skips to
//! `Sync`. Each expected transcript below names the frames by their protocol
//! type byte and is what PostgreSQL 18 answers, except where a case says it
//! pins a LakeSoul restriction.

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;

use crate::pipeline_wire::{self as wire, Wire};
use crate::support::{self, Harness};

/// `ParseComplete`, `BindComplete`, `CommandComplete` of [`Wire::insert`].
const INSERTED: &str = "1 2 C(INSERT 0 1)";

fn expect(case: &str, actual: &str, expected: &str) -> Result<()> {
    ensure!(
        actual == expected,
        "{case}:\n  expected {expected}\n  actual   {actual}"
    );
    Ok(())
}

/// The `pk_items` ids from `first` to `last` that `client` sees.
async fn ids(client: &Client, first: i64, last: i64) -> Result<Vec<i64>> {
    let rows = client
        .query(
            "SELECT id FROM pk_items WHERE id BETWEEN $1 AND $2 ORDER BY id",
            &[&first, &last],
        )
        .await
        .context("read pk_items")?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// Checks the published ids from the connection itself and from a peer.
async fn expect_ids(
    h: &Harness,
    wire: &mut Wire,
    range: (i64, i64),
    expected: &[i64],
) -> Result<()> {
    let (first, last) = range;
    let peer = ids(&h.lake, first, last).await?;
    ensure!(
        peer == expected,
        "a peer sees {peer:?}, expected {expected:?}"
    );
    wire.query(&format!(
        "SELECT count(*) FROM pk_items WHERE id BETWEEN {first} AND {last}"
    ))
    .send()
    .await?;
    expect(
        "the connection is usable and sees what is published",
        &wire.read_until_ready().await?,
        &format!("T D({}) C(SELECT 1) Z(I)", expected.len()),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_commits_or_rolls_back_at_sync() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            a_failing_statement_rolls_back_its_group(h).await?;
            groups_are_separate_transactions(h).await?;
            nothing_is_published_before_sync(h).await?;
            every_message_can_fail_the_group(h).await?;
            ddl_and_settings_follow_the_group(h).await?;
            a_single_query_joins_the_group(h).await?;
            a_multi_statement_query_ends_the_group(h).await
        })
    })
    .await
}

/// The reported defect: `7, 7, 8` in one pipeline must leave no row.
async fn a_failing_statement_rolls_back_its_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let before = h.authoritative_snapshot().await?;
    let transcript = wire.insert(7601).insert(7601).insert(7602).finish().await?;
    expect(
        "duplicate key",
        &transcript,
        &format!("{INSERTED} 1 2 E(23505) Z(I)"),
    )?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "the failed group left metadata or files behind"
    );
    expect_ids(h, &mut wire, (7601, 7602), &[]).await
}

/// One write holds three groups. The failure of the second undoes neither the
/// group before it nor the one after it.
async fn groups_are_separate_transactions(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.insert(7611).insert(7612).sync();
    wire.insert(7613).insert(7613).insert(7614).sync();
    wire.insert(7615).insert(7616).sync().send().await?;
    for (group, expected) in [
        ("first", format!("{INSERTED} {INSERTED} Z(I)")),
        ("second", format!("{INSERTED} 1 2 E(23505) Z(I)")),
        ("third", format!("{INSERTED} {INSERTED} Z(I)")),
    ] {
        expect(group, &wire.read_until_ready().await?, &expected)?;
    }
    expect_ids(h, &mut wire, (7611, 7616), &[7611, 7612, 7615, 7616]).await
}

/// `Flush` delivers results without ending the transaction, and the group's
/// later statements read its earlier ones.
async fn nothing_is_published_before_sync(h: &Harness) -> Result<()> {
    const COUNT: &str = "SELECT count(*) FROM pk_items WHERE id BETWEEN 7621 AND 7622";
    let mut wire = Wire::connect(h).await?;
    expect("flush", &wire.insert(7621).flush(3).await?, INSERTED)?;
    let peer = ids(&h.lake, 7621, 7622).await?;
    ensure!(peer.is_empty(), "published before Sync: {peer:?}");
    let transcript = wire.insert(7622).run(COUNT).flush(7).await?;
    expect(
        "read your writes",
        &transcript,
        &format!("{INSERTED} 1 2 D(2) C(SELECT 1)"),
    )?;
    let peer = ids(&h.lake, 7621, 7622).await?;
    ensure!(peer.is_empty(), "published before Sync: {peer:?}");
    expect("sync", &wire.finish().await?, "Z(I)")?;
    expect_ids(h, &mut wire, (7621, 7622), &[7621, 7622]).await
}

/// An error in any message, not only in `Execute`, rolls the group back and
/// skips the rest of it.
async fn every_message_can_fail_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let before = h.authoritative_snapshot().await?;

    wire.insert(7631)
        .parse("", "SELECT missing_column FROM pk_items");
    let transcript = wire.insert(7632).finish().await?;
    expect("Parse", &transcript, &format!("{INSERTED} E(42703) Z(I)"))?;

    wire.insert(7631).bind("", "no_such_statement", &[]);
    let transcript = wire.insert(7632).finish().await?;
    expect("Bind", &transcript, &format!("{INSERTED} E(26000) Z(I)"))?;

    wire.insert(7631).describe_portal("no_such_portal");
    let transcript = wire.insert(7632).finish().await?;
    expect(
        "Describe",
        &transcript,
        &format!("{INSERTED} E(34000) Z(I)"),
    )?;

    wire.insert(7631).execute("no_such_portal", 0);
    let transcript = wire.insert(7632).finish().await?;
    expect("Execute", &transcript, &format!("{INSERTED} E(34000) Z(I)"))?;

    ensure!(
        h.authoritative_snapshot().await? == before,
        "a failed group left metadata or files behind"
    );
    expect_ids(h, &mut wire, (7631, 7632), &[]).await
}

/// Staged DDL and session settings end the way the group ends.
async fn ddl_and_settings_follow_the_group(h: &Harness) -> Result<()> {
    const CREATE: &str = "CREATE TABLE pipeline_ddl (id BIGINT PRIMARY KEY)";
    const INSERT: &str = "INSERT INTO pipeline_ddl VALUES (1)";
    const COUNT: &str = "SELECT count(*) FROM pipeline_ddl";
    let mut wire = Wire::connect(h).await?;
    let transcript = wire
        .run("SET statement_timeout = '7s'")
        .run(CREATE)
        .run(INSERT)
        .run(INSERT)
        .finish()
        .await?;
    expect(
        "failed DDL group",
        &transcript,
        &format!("1 2 C(SET) 1 2 C(CREATE TABLE) {INSERTED} 1 2 E(23505) Z(I)"),
    )?;
    let transcript = wire.run("SHOW statement_timeout").finish().await?;
    expect("SET is undone", &transcript, "1 2 D(0) C(SELECT 1) Z(I)")?;
    ensure!(
        h.lake.query_one(COUNT, &[]).await.is_err(),
        "the failed group published its table"
    );

    let transcript = wire.run(CREATE).run(INSERT).finish().await?;
    expect(
        "DDL group",
        &transcript,
        &format!("1 2 C(CREATE TABLE) {INSERTED} Z(I)"),
    )?;
    let rows: i64 = h.lake.query_one(COUNT, &[]).await?.get(0);
    ensure!(rows == 1, "the table and its row commit together");
    Ok(())
}

fn simple_insert(id: i64) -> String {
    format!("INSERT INTO pk_items (id, val, label) VALUES ({id}, 1, 'simple')")
}

/// A `Query` with one statement joins the open transaction. It leaves it open
/// if it succeeds, which `ReadyForQuery` reports, and rolls it back if it
/// fails.
async fn a_single_query_joins_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.insert(7641).query(&simple_insert(7641)).send().await?;
    expect(
        "failing Query",
        &wire.read_until_ready().await?,
        &format!("{INSERTED} E(23505) Z(I)"),
    )?;
    expect_ids(h, &mut wire, (7641, 7649), &[]).await?;

    // Both endings commit. PostgreSQL 18.6 answers the lone `Sync` with `Z(I)`
    // too, but then fails the next statement with an internal error and loses
    // the rows; the later group is what it handles.
    for (id, later_group, expected) in [
        (7641, None, &[7641, 7642][..]),
        (7643, Some(7645), &[7641, 7642, 7643, 7644, 7645][..]),
    ] {
        wire.insert(id).query(&simple_insert(id + 1)).send().await?;
        expect(
            "Query",
            &wire.read_until_ready().await?,
            &format!("{INSERTED} C(INSERT 0 1) Z(T)"),
        )?;
        let peer = ids(&h.lake, id, id + 2).await?;
        ensure!(peer.is_empty(), "Query published the group: {peer:?}");
        let ending = match later_group {
            Some(id) => (wire.insert(id).finish().await?, format!("{INSERTED} Z(I)")),
            None => (wire.finish().await?, "Z(I)".to_string()),
        };
        expect("the end of the group", &ending.0, &ending.1)?;
        expect_ids(h, &mut wire, (7641, 7649), expected).await?;
    }
    Ok(())
}

/// The last statement of a multi-statement `Query` ends the transaction, with
/// the group before it.
async fn a_multi_statement_query_ends_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    for (second, answer, expected) in [
        (7656, "C(INSERT 0 1) E(23505) Z(I)", &[][..]),
        (
            7657,
            "C(INSERT 0 1) C(INSERT 0 1) Z(I)",
            &[7655, 7656, 7657][..],
        ),
    ] {
        let batch = format!("{}; {}", simple_insert(7656), simple_insert(second));
        wire.insert(7655).query(&batch).send().await?;
        expect(
            &batch,
            &wire.read_until_ready().await?,
            &format!("{INSERTED} {answer}"),
        )?;
        expect_ids(h, &mut wire, (7655, 7657), expected).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_transaction_control() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            an_explicit_block_survives_sync(h).await?;
            begin_adopts_the_group(h).await?;
            commit_and_rollback_end_the_group(h).await?;
            savepoints_need_an_explicit_block(h).await
        })
    })
    .await
}

/// `Sync` neither commits nor rolls back an explicit block, and a savepoint
/// recovers one that a pipeline failed.
async fn an_explicit_block_survives_sync(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let transcript = wire.run("BEGIN").insert(7651).finish().await?;
    expect(
        "BEGIN",
        &transcript,
        &format!("1 2 C(BEGIN) {INSERTED} Z(T)"),
    )?;
    let transcript = wire
        .run("SAVEPOINT s")
        .insert(7652)
        .insert(7651)
        .insert(7653)
        .finish()
        .await?;
    expect(
        "failed block",
        &transcript,
        &format!("1 2 C(SAVEPOINT) {INSERTED} 1 2 E(23505) Z(E)"),
    )?;
    let transcript = wire.run("SELECT 1").finish().await?;
    expect("still failed", &transcript, "E(25P02) Z(E)")?;
    let transcript = wire
        .run("ROLLBACK TO SAVEPOINT s")
        .insert(7654)
        .finish()
        .await?;
    expect(
        "recovered",
        &transcript,
        &format!("1 2 C(ROLLBACK) {INSERTED} Z(T)"),
    )?;
    let peer = ids(&h.lake, 7651, 7654).await?;
    ensure!(peer.is_empty(), "Sync published the block: {peer:?}");
    let transcript = wire.run("COMMIT").finish().await?;
    expect("COMMIT", &transcript, "1 2 C(COMMIT) Z(I)")?;
    expect_ids(h, &mut wire, (7651, 7654), &[7651, 7654]).await
}

/// `BEGIN` after a statement turns the implicit transaction, with what it
/// already wrote, into the explicit block.
async fn begin_adopts_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    for (end, expected) in [("ROLLBACK", &[][..]), ("COMMIT", &[7661, 7662][..])] {
        let transcript = wire.insert(7661).run("BEGIN").insert(7662).finish().await?;
        expect(
            "BEGIN inside a group",
            &transcript,
            &format!("{INSERTED} 1 2 C(BEGIN) {INSERTED} Z(T)"),
        )?;
        let peer = ids(&h.lake, 7661, 7662).await?;
        ensure!(peer.is_empty(), "Sync published the block: {peer:?}");
        let transcript = wire.run(end).finish().await?;
        expect(end, &transcript, &format!("1 2 C({end}) Z(I)"))?;
        expect_ids(h, &mut wire, (7661, 7662), expected).await?;
    }
    Ok(())
}

/// `COMMIT` and `ROLLBACK` end the implicit transaction early; the statements
/// after them start another one.
async fn commit_and_rollback_end_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let transcript = wire
        .insert(7671)
        .run("COMMIT")
        .insert(7672)
        .insert(7672)
        .finish()
        .await?;
    expect(
        "COMMIT inside a group",
        &transcript,
        &format!("{INSERTED} 1 2 C(COMMIT) {INSERTED} 1 2 E(23505) Z(I)"),
    )?;
    expect_ids(h, &mut wire, (7671, 7672), &[7671]).await?;

    let transcript = wire
        .insert(7673)
        .run("ROLLBACK")
        .insert(7674)
        .finish()
        .await?;
    expect(
        "ROLLBACK inside a group",
        &transcript,
        &format!("{INSERTED} 1 2 C(ROLLBACK) {INSERTED} Z(I)"),
    )?;
    expect_ids(h, &mut wire, (7673, 7674), &[7674]).await
}

async fn savepoints_need_an_explicit_block(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    for command in [
        "SAVEPOINT s",
        "RELEASE SAVEPOINT s",
        "ROLLBACK TO SAVEPOINT s",
    ] {
        let transcript = wire.insert(7681).run(command).finish().await?;
        expect(
            command,
            &transcript,
            &format!("{INSERTED} 1 2 E(25P01) Z(I)"),
        )?;
    }
    expect_ids(h, &mut wire, (7681, 7681), &[]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_interruptions_leave_nothing_behind() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            a_closed_connection_rolls_back(h).await?;
            a_cancelled_statement_rolls_back(h).await?;
            a_failed_commit_is_reported_at_sync(h).await
        })
    })
    .await
}

/// A client that leaves before `Sync`, politely or not, commits nothing.
async fn a_closed_connection_rolls_back(h: &Harness) -> Result<()> {
    let before = h.authoritative_snapshot().await?;
    for terminate in [false, true] {
        let mut wire = Wire::connect(h).await?;
        let transcript = wire.insert(7691).insert(7692).flush(6).await?;
        expect("staged", &transcript, &format!("{INSERTED} {INSERTED}"))?;
        if terminate {
            wire.terminate().send().await?;
        }
        drop(wire);
        // The server deletes the staged files in a background task.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while h.authoritative_snapshot().await? != before {
            ensure!(
                tokio::time::Instant::now() < deadline,
                "terminate={terminate}: the closed connection left its writes behind"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    Ok(())
}

/// The error itself ends the transaction: a peer can write the same key before
/// the cancelled client sends `Sync`.
async fn a_cancelled_statement_rolls_back(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let before = h.authoritative_snapshot().await?;
    expect("staged", &wire.insert(7701).flush(3).await?, INSERTED)?;
    let key = wire.cancel_key();
    let repeat_cancel = async {
        loop {
            wire::cancel(h, &key).await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let transcript = wire
        .run("SELECT count(*) FROM generate_series(1, 4000000000)")
        .flush(2)
        .await?;
    expect("the statement is prepared", &transcript, "1 2")?;
    let transcript = tokio::select! {
        frame = wire.read(1) => frame?,
        cancelled = repeat_cancel => {
            cancelled?;
            unreachable!("the cancel loop only ends with an error")
        }
    };
    expect("cancelled", &transcript, "E(57014)")?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "the cancelled group left metadata or files behind"
    );
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7701, 2, 'peer')",
            &[],
        )
        .await
        .context("a peer writes the key before the cancelled client's Sync")?;
    let transcript = wire.insert(7702).finish().await?;
    expect("skipped to Sync", &transcript, "Z(I)")?;
    expect_ids(h, &mut wire, (7701, 7702), &[7701]).await
}

/// The commit happens at `Sync`, so that is where a lost race is reported. The
/// client gets the error and its `ReadyForQuery`, not a silent wait for
/// another `Sync`.
async fn a_failed_commit_is_reported_at_sync(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let transcript = wire
        .run("SET statement_timeout = '7s'")
        .insert(7711)
        .insert(7712)
        .flush(9)
        .await?;
    expect(
        "staged",
        &transcript,
        &format!("1 2 C(SET) {INSERTED} {INSERTED}"),
    )?;
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES (7711, 2, 'peer')",
            &[],
        )
        .await
        .context("a peer wins the race")?;
    expect("sync", &wire.finish().await?, "E(40001) Z(I)")?;
    let transcript = wire.run("SHOW statement_timeout").finish().await?;
    expect("SET is undone", &transcript, "1 2 D(0) C(SELECT 1) Z(I)")?;
    expect_ids(h, &mut wire, (7711, 7712), &[7711]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_holds_and_releases_resources() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            an_unexpected_message_ends_a_copy(h).await?;
            waiting_inside_a_group_is_not_idle(h).await?;
            an_adopted_group_can_be_idle(h).await
        })
    })
    .await
}

/// What the clients of the server hold: statement slots, open transactions and
/// staged files.
async fn expect_held(h: &Harness, case: &str, expected: [f64; 3]) -> Result<()> {
    let mut held = [0.0; 3];
    for (value, gauge) in held.iter_mut().zip([
        "lakesoul_active_queries",
        "lakesoul_open_transactions",
        "lakesoul_staged_files",
    ]) {
        *value = support::scrape_metric(h.metrics_addr, gauge, &[])
            .await?
            .with_context(|| format!("{gauge} is not exported"))?;
    }
    ensure!(
        held == expected,
        "{case}: holds {held:?} [slots, transactions, files], expected {expected:?}"
    );
    Ok(())
}

/// Any message but `Flush` and `Sync` ends an open COPY with an error. The
/// statement slot, the writer and its files are gone when the error arrives, so
/// nothing below waits for them, and the connection stays open throughout.
async fn an_unexpected_message_ends_a_copy(h: &Harness) -> Result<()> {
    // Without a primary key there is no sort, so the writer opens its file on
    // the first batch and not at `CopyDone`.
    const APPEND: &str = "COPY copy_broken FROM STDIN";
    h.lake
        .batch_execute("CREATE TABLE copy_broken (id BIGINT, label TEXT)")
        .await
        .context("create the table")?;
    h.lake
        .batch_execute("INSERT INTO copy_broken VALUES (-1, 'published')")
        .await
        .context("publish a row, which creates the table's directory")?;
    let before = h.authoritative_snapshot().await?;
    let mut wire = Wire::connect(h).await?;
    expect_held(h, "before", [0.0, 0.0, 0.0]).await?;

    // In a pipeline, the error also rolls back what the group wrote before.
    wire.insert(7760).run(APPEND).send().await?;
    expect("group", &wire.read(6).await?, "1 2 C(INSERT 0 1) 1 2 G")?;
    interrupt_copy(h, &mut wire, "group", [1.0, 1.0, 1.0]).await?;
    expect_held(h, "failed group", [0.0, 0.0, 0.0]).await?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "the failed group left metadata or files behind"
    );
    expect("group", &wire.finish().await?, "Z(I)")?;

    // An explicit block fails, but stays open until the client ends it.
    let transcript = wire.run("BEGIN").finish().await?;
    expect("block", &transcript, "1 2 C(BEGIN) Z(T)")?;
    wire.run(APPEND).send().await?;
    expect("block", &wire.read(3).await?, "1 2 G")?;
    interrupt_copy(h, &mut wire, "block", [1.0, 1.0, 0.0]).await?;
    expect_held(h, "failed block", [0.0, 1.0, 0.0]).await?;
    expect("block", &wire.finish().await?, "Z(E)")?;
    let transcript = wire.run("ROLLBACK").finish().await?;
    expect("block", &transcript, "1 2 C(ROLLBACK) Z(I)")?;

    // A simple COPY does not wait for `Sync` to recover.
    wire.query(APPEND).send().await?;
    expect("simple", &wire.read(1).await?, "G")?;
    interrupt_copy(h, &mut wire, "simple", [1.0, 0.0, 0.0]).await?;
    expect("simple", &wire.read(1).await?, "Z(I)")?;
    expect_held(h, "failed simple COPY", [0.0, 0.0, 0.0]).await?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "a failed COPY left metadata or files behind"
    );

    wire.run(COPY).copy_data("7760\t1\tcopy\n").copy_done();
    let transcript = wire.finish().await?;
    expect("next COPY", &transcript, "1 2 G C(COPY 1) Z(I)")?;
    expect_ids(h, &mut wire, (7760, 7760), &[7760]).await
}

/// Sends an open COPY enough rows to start its writer, then a `Parse`, and
/// reads the error. `held` is what the clients hold in between.
async fn interrupt_copy(
    h: &Harness,
    wire: &mut Wire,
    case: &str,
    held: [f64; 3],
) -> Result<()> {
    // The writer starts with the first full batch of 8192 rows.
    let rows: String = (0..12_000).map(|id| format!("{id}\tcopy\n")).collect();
    let files = h.table_file_bytes("copy_broken").await?.len();
    wire.copy_data(&rows).send().await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while h.table_file_bytes("copy_broken").await?.len() == files {
        ensure!(
            tokio::time::Instant::now() < deadline,
            "{case}: the COPY opened no file"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    expect_held(h, case, held).await?;
    wire.parse("", "SELECT 1").send().await?;
    expect(case, &wire.read(1).await?, "E(08P01)")
}

/// `idle_in_transaction_session_timeout` does not count the time between the
/// messages of a pipeline: PostgreSQL starts that timer only with a
/// `ReadyForQuery`. Until `Sync` the group keeps what it holds, with or without
/// a timeout, and nothing of it is published.
async fn waiting_inside_a_group_is_not_idle(h: &Harness) -> Result<()> {
    const SET: &str = "SELECT set_config('application_name', 'paused', false)";
    const PAUSE: Duration = Duration::from_millis(300);
    let mut wire = Wire::connect(h).await?;
    for (timeout, id) in [("100ms", 7721), ("0", 7723)] {
        let set = format!("SET idle_in_transaction_session_timeout = '{timeout}'");
        expect("SET", &wire.run(&set).finish().await?, "1 2 C(SET) Z(I)")?;

        expect("staged", &wire.insert(id).flush(3).await?, INSERTED)?;
        tokio::time::sleep(PAUSE).await;
        expect_held(h, "paused after a write", [0.0, 1.0, 1.0]).await?;
        let peer = ids(&h.lake, id, id + 1).await?;
        ensure!(peer.is_empty(), "published before Sync: {peer:?}");
        let transcript = wire.insert(id + 1).finish().await?;
        expect("after a pause", &transcript, &format!("{INSERTED} Z(I)"))?;
        expect_held(h, "after Sync", [0.0, 0.0, 0.0]).await?;

        let transcript = wire.run(SET).flush(4).await?;
        expect("set_config", &transcript, "1 2 D(paused) C(SELECT 1)")?;
        tokio::time::sleep(PAUSE).await;
        expect_held(h, "paused after set_config", [0.0, 1.0, 0.0]).await?;
        expect("only Sync", &wire.finish().await?, "Z(I)")?;
        expect_held(h, "after Sync", [0.0, 0.0, 0.0]).await?;
    }
    expect_ids(h, &mut wire, (7721, 7724), &[7721, 7722, 7723, 7724]).await
}

/// `BEGIN` makes the group an explicit block, which can time out after `Sync`.
async fn an_adopted_group_can_be_idle(h: &Harness) -> Result<()> {
    let before = h.authoritative_snapshot().await?;
    let mut wire = Wire::connect(h).await?;
    let set = "SET idle_in_transaction_session_timeout = '100ms'";
    expect("SET", &wire.run(set).finish().await?, "1 2 C(SET) Z(I)")?;
    let transcript = wire.insert(7725).run("BEGIN").finish().await?;
    expect(
        "BEGIN",
        &transcript,
        &format!("{INSERTED} 1 2 C(BEGIN) Z(T)"),
    )?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    wire.query("SELECT 1").send().await?;
    expect("expired", &wire.read(1).await?, "E(25P03)")?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "the expired block left metadata or files behind"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_keeps_single_statement_semantics() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            reads_start_at_once(h).await?;
            effects_of_reads_follow_the_group(h).await?;
            suspended_portals_resume(h).await?;
            completed_portals_do_not_run_again(h).await?;
            an_error_drops_every_portal(h).await?;
            messages_may_arrive_one_by_one(h).await?;
            copy_joins_the_group(h).await?;
            unstaged_statements_run_alone(h).await
        })
    })
    .await
}

/// A read answers its `Execute` without a `Flush` or `Sync`, like PostgreSQL
/// once its output buffer is full, and a cancel or the timeout stops it.
async fn reads_start_at_once(h: &Harness) -> Result<()> {
    // 20 MB: more than the socket buffers hold, so the cancel finds it sending.
    const ROWS: &str = "SELECT repeat('x', 4096) FROM generate_series(1, 5000)";
    let mut wire = Wire::connect(h).await?;
    for (sql, frames, first) in [
        (ROWS.to_string(), 3, "1 2 D("),
        (format!("COPY ({ROWS}) TO STDOUT"), 4, "1 2 H d"),
    ] {
        wire.run(&sql).send().await?;
        let transcript = wire.read(frames).await?;
        ensure!(transcript.starts_with(first), "{sql}: got {transcript}");
        wire::cancel(h, &wire.cancel_key()).await?;
        let error = wire.read_until(b'E').await?;
        expect(&sql, &error, "E(57014)")?;
        expect(&sql, &wire.finish().await?, "Z(I)")?;
    }

    wire.run("SET statement_timeout = '200ms'").finish().await?;
    let count = "SELECT count(*) FROM generate_series(1, 4000000000)";
    wire.run(count).send().await?;
    expect("timeout", &wire.read(3).await?, "1 2 E(57014)")?;
    expect("timeout", &wire.finish().await?, "Z(I)")?;
    wire.run("RESET statement_timeout").finish().await?;

    // A write waits for the next message, but a cancel still reaches it.
    wire.insert(7732).send().await?;
    expect("prepared", &wire.read(2).await?, "1 2")?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    wire::cancel(h, &wire.cancel_key()).await?;
    expect("cancelled write", &wire.read(1).await?, "E(57014)")?;
    expect("cancelled write", &wire.finish().await?, "Z(I)")?;
    expect_ids(h, &mut wire, (7732, 7732), &[]).await
}

/// `set_config` changes the session from inside a `SELECT`.
async fn effects_of_reads_follow_the_group(h: &Harness) -> Result<()> {
    const SET: &str = "SELECT set_config('application_name', 'pipeline', false)";
    const SHOW: &str = "SELECT current_setting('application_name')";
    let mut wire = Wire::connect(h).await?;
    let answer = "1 2 D(pipeline) C(SELECT 1)";
    let before = wire.run(SHOW).finish().await?;
    let transcript = wire.run(SET).insert(7733).insert(7733).finish().await?;
    expect(
        "failed group",
        &transcript,
        &format!("{answer} {INSERTED} 1 2 E(23505) Z(I)"),
    )?;
    expect("undone", &wire.run(SHOW).finish().await?, &before)?;
    for (case, sql) in [("alone", SET), ("kept", SHOW)] {
        let transcript = wire.run(sql).finish().await?;
        expect(case, &transcript, &format!("{answer} Z(I)"))?;
    }
    Ok(())
}

/// A portal resumes inside its group, and a suspended named portal of a single
/// `Execute` still resumes after its `Sync`. PostgreSQL drops that portal
/// (`34000`); LakeSoul has always kept it.
async fn suspended_portals_resume(h: &Harness) -> Result<()> {
    const ROWS: &str = "SELECT * FROM generate_series(1, 3)";
    let mut wire = Wire::connect(h).await?;
    wire.insert(7731).parse("", ROWS).bind("p", "", &[]);
    let transcript = wire.execute("p", 1).execute("p", 0).finish().await?;
    expect(
        "inside a group",
        &transcript,
        &format!("{INSERTED} 1 2 D(1) s D(2) D(3) C(SELECT 2) Z(I)"),
    )?;
    expect_ids(h, &mut wire, (7731, 7731), &[7731]).await?;

    wire.parse("", ROWS).bind("p", "", &[]);
    let transcript = wire.execute("p", 1).finish().await?;
    expect("suspended", &transcript, "1 2 D(1) s Z(I)")?;
    let transcript = wire.execute("p", 1).finish().await?;
    expect("suspended again", &transcript, "D(2) s Z(I)")?;
    let transcript = wire.execute("p", 0).finish().await?;
    expect("across Sync", &transcript, "D(3) C(SELECT 1) Z(I)")
}

/// A completed write can still be described, but cannot run again (`55000`).
/// Only a closed portal or one whose transaction ended is missing (`34000`).
async fn completed_portals_do_not_run_again(h: &Harness) -> Result<()> {
    const BUMP: &str = "UPDATE pk_items SET val = val + 1 WHERE id = $1";
    let mut wire = Wire::connect(h).await?;
    let answer = format!("{INSERTED} Z(I)");
    expect("row", &wire.insert(7738).finish().await?, &answer)?;

    wire.parse("bump", BUMP).bind("p", "bump", &[7738]);
    let transcript = wire.execute("p", 0).finish().await?;
    expect("alone", &transcript, "1 2 C(UPDATE 1) Z(I)")?;
    let transcript = wire.execute("p", 0).finish().await?;
    expect("after Sync", &transcript, "E(34000) Z(I)")?;

    for portal in ["p", ""] {
        wire.bind(portal, "bump", &[7738]).execute(portal, 0);
        let transcript = wire
            .describe_portal(portal)
            .execute(portal, 0)
            .finish()
            .await?;
        expect("in its group", &transcript, "2 C(UPDATE 1) n E(55000) Z(I)")?;
        let transcript = wire.execute(portal, 0).finish().await?;
        expect("after abort", &transcript, "E(34000) Z(I)")?;
    }

    // Sync does not end an explicit block. No execution slot is needed to
    // remember that the portal is done.
    wire.run("BEGIN").bind("p", "bump", &[7738]).execute("p", 0);
    let transcript = wire.finish().await?;
    expect("explicit", &transcript, "1 2 C(BEGIN) 2 C(UPDATE 1) Z(T)")?;
    expect_held(h, "completed write", [0.0, 1.0, 1.0]).await?;
    let transcript = wire.describe_portal("p").execute("p", 0).finish().await?;
    expect("still done", &transcript, "n E(55000) Z(E)")?;
    let transcript = wire.run("ROLLBACK").finish().await?;
    expect("rollback", &transcript, "1 2 C(ROLLBACK) Z(I)")?;
    expect(
        "ended",
        &wire.execute("p", 0).finish().await?,
        "E(34000) Z(I)",
    )?;

    // Close first, then reuse the name for a new write in the same group.
    wire.bind("p", "bump", &[7738])
        .execute("p", 0)
        .close(b'P', "p");
    wire.bind("p", "bump", &[7738])
        .execute("p", 0)
        .close(b'P', "p");
    let transcript = wire.execute("p", 0).finish().await?;
    expect(
        "closed",
        &transcript,
        "2 C(UPDATE 1) 3 2 C(UPDATE 1) 3 E(34000) Z(I)",
    )?;
    let transcript = wire
        .run("SELECT val FROM pk_items WHERE id = 7738")
        .finish()
        .await?;
    expect("one update", &transcript, "1 2 D(2) C(SELECT 1) Z(I)")?;

    // A fresh unnamed binding to a genuinely empty statement must not inherit
    // the completed command's marker. Empty queries allow repeated Execute.
    wire.bind("", "bump", &[7738]).execute("", 0);
    wire.parse("empty", "").bind("", "empty", &[]);
    let transcript = wire.execute("", 0).execute("", 0).finish().await?;
    expect("empty rebind", &transcript, "2 C(UPDATE 1) 1 2 I I Z(I)")
}

/// An error ends the transaction and its portals, also if nothing was written
/// yet: one that was only bound must not run later. Statements stay prepared.
async fn an_error_drops_every_portal(h: &Harness) -> Result<()> {
    const INSERT: &str = "INSERT INTO pk_items (id, val, label) VALUES ($1, 1, 'portal')";
    let mut wire = Wire::connect(h).await?;
    wire.parse("ins", INSERT)
        .parse("rows", "SELECT * FROM generate_series(1, 3)");
    expect("prepared", &wire.finish().await?, "1 1 Z(I)")?;

    for (failing, error) in [
        ("SELECT missing_column FROM pk_items", "E(42703)"),
        ("SELECT CAST('x' AS BIGINT)", "1 2 E("),
    ] {
        wire.bind("bound", "ins", &[7739])
            .bind("paged", "rows", &[]);
        let transcript = wire.execute("paged", 2).run(failing).finish().await?;
        ensure!(
            transcript.starts_with(&format!("2 2 D(1) D(2) s {error}"))
                && transcript.ends_with(" Z(I)"),
            "{failing}: got {transcript}"
        );
        for portal in ["bound", "paged"] {
            let transcript = wire.execute(portal, 0).finish().await?;
            expect(portal, &transcript, "E(34000) Z(I)")?;
        }
    }
    expect_ids(h, &mut wire, (7739, 7739), &[]).await?;
    wire.bind("bound", "ins", &[7739]).execute("bound", 0);
    let transcript = wire.finish().await?;
    expect("still prepared", &transcript, "2 C(INSERT 0 1) Z(I)")?;
    expect_ids(h, &mut wire, (7739, 7739), &[7739]).await
}

/// Only the order of the messages counts, not how they are packed: every
/// message arrives here in a TCP segment of its own, after a pause.
async fn messages_may_arrive_one_by_one(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.insert(7735).insert(7735).sync().send_slowly().await?;
    expect(
        "a group",
        &wire.read_until_ready().await?,
        &format!("{INSERTED} 1 2 E(23505) Z(I)"),
    )?;
    expect_ids(h, &mut wire, (7735, 7735), &[]).await?;

    // Not stageable, and still alone before its `Sync`.
    for (sql, tag) in [
        (
            "CREATE INDEX slow_idx ON pk_items USING gin (label)",
            "CREATE INDEX",
        ),
        ("DROP INDEX slow_idx", "DROP INDEX"),
    ] {
        wire.run(sql).sync().send_slowly().await?;
        expect(
            sql,
            &wire.read_until_ready().await?,
            &format!("1 2 C({tag}) Z(I)"),
        )?;
    }
    Ok(())
}

const COPY: &str = "COPY pk_items (id, val, label) FROM STDIN";

/// `COPY FROM STDIN` is one more statement of its group: it answers without a
/// `Flush` or `Sync`, publishes at `Sync`, and statements can follow it.
async fn copy_joins_the_group(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    let before = h.authoritative_snapshot().await?;
    // What the group inserts before the COPY, copies, and inserts after it.
    for (first, copied, last, answer, expected) in [
        (Some(7741), 7741, None, "E(23505)", &[][..]),
        (None, 7741, Some(7741), "C(COPY 1) 1 2 E(23505)", &[][..]),
        (None, 7741, None, "C(COPY 1)", &[7741][..]),
        (
            Some(7742),
            7743,
            Some(7744),
            "C(COPY 1) 1 2 C(INSERT 0 1)",
            &[7741, 7742, 7743, 7744][..],
        ),
    ] {
        if let Some(id) = first {
            expect("before COPY", &wire.insert(id).flush(3).await?, INSERTED)?;
        }
        wire.run(COPY).send().await?;
        expect("COPY", &wire.read(3).await?, "1 2 G")?;
        // Clients may send a `Sync` with the `Execute`; COPY ignores it.
        wire.sync()
            .copy_data(&format!("{copied}\t1\tcopy\n"))
            .copy_done();
        if let Some(id) = last {
            wire.insert(id);
        }
        expect("CopyDone", &wire.finish().await?, &format!("{answer} Z(I)"))?;
        if expected.is_empty() {
            ensure!(
                h.authoritative_snapshot().await? == before,
                "{answer}: the failed group left metadata or files behind"
            );
        }
        expect_ids(h, &mut wire, (7741, 7744), expected).await?;
    }

    wire.run(COPY).copy_data("7745\t1\tcopy\n").copy_done();
    let transcript = wire.flush(4).await?;
    expect("staged COPY", &transcript, "1 2 G C(COPY 1)")?;
    let peer = ids(&h.lake, 7745, 7745).await?;
    ensure!(peer.is_empty(), "COPY published before Sync: {peer:?}");
    drop(wire);
    let mut wire = Wire::connect(h).await?;
    expect_ids(h, &mut wire, (7745, 7745), &[]).await
}

/// LakeSoul cannot roll back `TRUNCATE` or index DDL. Alone before its `Sync`
/// such a statement runs as it always did. In a longer group, or before a
/// `Flush`, more could follow and fail: it is refused and the group is rolled
/// back.
async fn unstaged_statements_run_alone(h: &Harness) -> Result<()> {
    const INDEX: &str = "CREATE INDEX pipeline_idx ON pk_items USING gin (label)";
    let mut wire = Wire::connect(h).await?;
    expect(
        "CREATE INDEX",
        &wire.run(INDEX).finish().await?,
        "1 2 C(CREATE INDEX) Z(I)",
    )?;
    // Some drivers close the portal in the same write.
    let transcript = wire
        .run("DROP INDEX pipeline_idx")
        .close(b'P', "")
        .finish()
        .await?;
    expect("DROP INDEX", &transcript, "1 2 C(DROP INDEX) 3 Z(I)")?;

    let before = h.authoritative_snapshot().await?;
    // `Execute` refuses `TRUNCATE`. `Parse` already refuses index DDL, once the
    // group has a transaction.
    for (sql, refused) in [
        ("TRUNCATE TABLE pk_items", "1 2 E(0A000)"),
        (INDEX, "E(0A000)"),
    ] {
        let transcript = wire.insert(7751).run(sql).insert(7752).finish().await?;
        expect(sql, &transcript, &format!("{INSERTED} {refused} Z(I)"))?;
        let transcript = wire.run(sql).insert(7751).finish().await?;
        expect(sql, &transcript, "1 2 E(0A000) Z(I)")?;
    }
    // An invalid `Close` fails, so it cannot be passed over to find `Sync`.
    wire.run("TRUNCATE TABLE pk_items").close(b'x', "");
    let transcript = wire.finish().await?;
    expect("invalid Close", &transcript, "1 2 E(0A000) Z(I)")?;
    let transcript = wire.run("TRUNCATE TABLE pk_items").flush(3).await?;
    expect("Flush is not Sync", &transcript, "1 2 E(0A000)")?;
    expect("its Sync", &wire.finish().await?, "Z(I)")?;
    ensure!(
        h.authoritative_snapshot().await? == before,
        "a refused group left metadata or files behind"
    );
    expect(
        "TRUNCATE",
        &wire.run("TRUNCATE TABLE pk_items").finish().await?,
        "1 2 C(TRUNCATE TABLE) Z(I)",
    )?;
    let left: i64 = h
        .lake
        .query_one("SELECT count(*) FROM pk_items", &[])
        .await?
        .get(0);
    ensure!(left == 0, "TRUNCATE left {left} rows");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipeline_looks_past_every_close() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            closes_leave_a_statement_alone(h).await?;
            what_follows_the_closes_joins_the_group(h).await?;
            a_failed_execute_skips_its_closes(h).await?;
            an_interrupted_wait_drops_the_closes(h).await?;
            a_declared_cursor_can_be_closed(h).await
        })
    })
    .await
}

const TRUNCATE: &str = "TRUNCATE TABLE pk_items";
/// More than the server reads from the socket at once.
const LONG_TRAIN: usize = 20_000;

/// Queues `count` valid `Close`s: of `targets` in turn, and between them of
/// names that never existed, each a different one.
fn close_all(wire: &mut Wire, targets: &[(u8, &str)], count: usize) {
    for index in 0..count {
        if index % 2 == 0 {
            let (kind, name) = targets[index / 2 % targets.len()];
            wire.close(kind, name);
        } else {
            let kind = if index % 4 == 1 { b'P' } else { b'S' };
            wire.close(kind, &format!("missing_{index}"));
        }
    }
}

/// `count` times `CloseComplete`, each with a space before it.
fn closed(count: usize) -> String {
    " 3".repeat(count)
}

/// Any number of `Close`s may stand between `Execute` and `Sync`. Each gets its
/// answer, and those of real objects take effect.
async fn closes_leave_a_statement_alone(h: &Harness) -> Result<()> {
    // The portal that runs and its statement, another pair, and an empty pair.
    const TARGETS: &[(u8, &str)] = &[
        (b'P', "running"),
        (b'S', "truncate"),
        (b'P', "bound"),
        (b'S', "other"),
        (b'P', "empty"),
        (b'S', "empty"),
        (b'P', ""),
        (b'S', ""),
    ];
    for (id, count) in [
        (7801, 0),
        (7802, 7),
        (7803, 8),
        (7804, 9),
        (7805, LONG_TRAIN),
    ] {
        let mut wire = Wire::connect(h).await?;
        let transcript = wire
            .insert(id)
            .parse("other", "SELECT 1")
            .bind("bound", "other", &[])
            .parse("empty", "")
            .bind("empty", "empty", &[])
            .finish()
            .await?;
        expect("prepare", &transcript, &format!("{INSERTED} 1 2 1 2 Z(I)"))?;

        wire.parse("truncate", TRUNCATE)
            .bind("running", "truncate", &[])
            .execute("running", 0);
        close_all(&mut wire, TARGETS, count);
        let transcript = wire.finish().await?;
        ensure!(
            transcript == format!("1 2 C(TRUNCATE TABLE){} Z(I)", closed(count)),
            "{count} closes: got {transcript:.200}"
        );
        expect_ids(h, &mut wire, (7801, 7805), &[]).await?;

        if count == LONG_TRAIN {
            for portal in ["running", "bound", "empty"] {
                let transcript = wire.describe_portal(portal).finish().await?;
                expect(portal, &transcript, "E(34000) Z(I)")?;
            }
            for statement in ["truncate", "other", "empty"] {
                let transcript = wire.bind("", statement, &[]).finish().await?;
                expect(statement, &transcript, "E(26000) Z(I)")?;
            }
        }
    }
    Ok(())
}

/// A statement, an invalid `Close` or a `Flush` after the `Close`s still opens
/// the group, and is itself processed once.
async fn what_follows_the_closes_joins_the_group(h: &Harness) -> Result<()> {
    const TARGETS: &[(u8, &str)] = &[(b'P', ""), (b'S', "")];
    let mut wire = Wire::connect(h).await?;
    expect(
        "row",
        &wire.insert(7811).finish().await?,
        &format!("{INSERTED} Z(I)"),
    )?;
    for count in [9, LONG_TRAIN] {
        let closed = closed(count);
        wire.run(TRUNCATE);
        close_all(&mut wire, TARGETS, count);
        let transcript = wire.insert(7812).finish().await?;
        expect("then a statement", &transcript, "1 2 E(0A000) Z(I)")?;

        wire.run(TRUNCATE);
        close_all(&mut wire, TARGETS, count);
        let transcript = wire.close(b'x', "").finish().await?;
        expect("then an invalid Close", &transcript, "1 2 E(0A000) Z(I)")?;

        wire.run(TRUNCATE);
        close_all(&mut wire, TARGETS, count);
        expect("then Flush", &wire.flush(3).await?, "1 2 E(0A000)")?;
        expect("its Sync", &wire.finish().await?, "Z(I)")?;

        wire.insert(7812);
        close_all(&mut wire, TARGETS, count);
        let transcript = wire.insert(7812).insert(7813).finish().await?;
        ensure!(
            transcript == format!("{INSERTED}{closed} 1 2 E(23505) Z(I)"),
            "a later failure after {count} closes: got {transcript:.200}"
        );
        expect_ids(h, &mut wire, (7811, 7819), &[7811]).await?;
    }

    wire.insert(7812);
    close_all(&mut wire, TARGETS, 9);
    let transcript = wire.insert(7813).finish().await?;
    let answer = format!("{INSERTED}{} {INSERTED} Z(I)", closed(9));
    expect("a later success", &transcript, &answer)?;
    expect_ids(h, &mut wire, (7811, 7819), &[7811, 7812, 7813]).await
}

/// The error of the `Execute` skips to `Sync`, so nothing is closed.
async fn a_failed_execute_skips_its_closes(h: &Harness) -> Result<()> {
    const INSERT: &str = "INSERT INTO pk_items (id, val, label) VALUES ($1, 1, 'kept')";
    let mut wire = Wire::connect(h).await?;
    wire.parse("ins", INSERT)
        .bind("", "ins", &[7821])
        .execute("", 0);
    let transcript = wire.finish().await?;
    expect("row", &transcript, "1 2 C(INSERT 0 1) Z(I)")?;

    wire.bind("", "ins", &[7821]).execute("", 0);
    close_all(&mut wire, &[(b'S', "ins")], 9);
    let transcript = wire.finish().await?;
    expect("duplicate key", &transcript, "2 E(23505) Z(I)")?;
    let transcript = wire
        .bind("", "ins", &[7822])
        .execute("", 0)
        .finish()
        .await?;
    expect("still prepared", &transcript, "2 C(INSERT 0 1) Z(I)")?;
    expect_ids(h, &mut wire, (7821, 7822), &[7821, 7822]).await
}

/// While the server waits for the end of the `Close`s, a cancel stops the
/// statement and a lost connection never runs it. Neither closes anything.
async fn an_interrupted_wait_drops_the_closes(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    expect(
        "row",
        &wire.insert(7831).finish().await?,
        &format!("{INSERTED} Z(I)"),
    )?;
    wire.parse("truncate", TRUNCATE)
        .bind("", "truncate", &[])
        .execute("", 0);
    close_all(&mut wire, &[(b'S', "truncate")], LONG_TRAIN);
    wire.send().await?;
    expect("prepared", &wire.read(2).await?, "1 2")?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    wire::cancel(h, &wire.cancel_key()).await?;
    expect("cancelled", &wire.read(1).await?, "E(57014)")?;
    close_all(&mut wire, &[(b'S', "truncate")], 9);
    expect("skipped to Sync", &wire.finish().await?, "Z(I)")?;
    let transcript = wire.bind("", "truncate", &[]).finish().await?;
    expect("still prepared", &transcript, "2 Z(I)")?;
    expect_ids(h, &mut wire, (7831, 7831), &[7831]).await?;

    let mut lost = Wire::connect(h).await?;
    lost.run(TRUNCATE);
    close_all(&mut lost, &[(b'P', "")], LONG_TRAIN);
    lost.send().await?;
    expect("prepared", &lost.read(2).await?, "1 2")?;
    drop(lost);
    tokio::time::sleep(Duration::from_millis(300)).await;
    expect_ids(h, &mut wire, (7831, 7831), &[7831]).await
}

/// `DECLARE` creates its portal after the server has read the `Close` for it.
async fn a_declared_cursor_can_be_closed(h: &Harness) -> Result<()> {
    const DECLARE: &str = "DECLARE late CURSOR FOR SELECT 1";
    let mut wire = Wire::connect(h).await?;
    let answer = format!("1 2 C(DECLARE CURSOR){} Z(I)", closed(12));
    // A cursor that was left open would make the second round fail.
    for round in 1..=2 {
        wire.run(DECLARE);
        close_all(&mut wire, &[(b'S', "late"), (b'P', "late")], 12);
        expect("closed", &wire.finish().await?, &answer)?;
        let transcript = wire.describe_portal("late").finish().await?;
        expect(&format!("round {round}"), &transcript, "E(34000) Z(I)")?;
    }
    wire.run(DECLARE);
    close_all(&mut wire, &[(b'S', "late"), (b'P', "other")], 12);
    expect("not closed", &wire.finish().await?, &answer)?;
    let transcript = wire.describe_portal("late").finish().await?;
    expect("still open", &transcript, "T Z(I)")
}
