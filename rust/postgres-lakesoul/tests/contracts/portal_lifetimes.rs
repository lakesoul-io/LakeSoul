// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! How long a portal lives inside a transaction block.
//!
//! A portal belongs to the savepoint level it was bound in: `ROLLBACK TO`
//! drops the later ones, whatever they did, and leaves the earlier ones where
//! they are. The transcripts are what PostgreSQL 18.6 answers, except for the
//! `CLOSE CURSOR` tag of `CLOSE ALL`. An error hides what follows it up to
//! `Sync`, so `Describe` and `Execute` of a missing portal are probed apart.

use anyhow::{Context, Result, bail, ensure};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Row};

use crate::pipeline_wire::Wire;
use crate::support::{self, Harness};

const BUMP: &str = "UPDATE pk_items SET val = val + 1 WHERE id = $1";
const ROWS: &str = "SELECT * FROM generate_series(1, 5)";
const ROLLED_BACK: &str = "C(ROLLBACK) Z(T)";

fn expect(case: &str, actual: &str, expected: &str) -> Result<()> {
    ensure!(
        actual == expected,
        "{case}:\n  expected {expected}\n  actual   {actual}"
    );
    Ok(())
}

async fn query(wire: &mut Wire, sql: &str) -> Result<String> {
    wire.query(sql).send().await?;
    wire.read_until_ready().await
}

async fn expect_query(wire: &mut Wire, sql: &str, expected: &str) -> Result<()> {
    expect(sql, &query(wire, sql).await?, expected)
}

/// A connection with an open block and the statements the cases bind.
async fn open_block(h: &Harness) -> Result<Wire> {
    let mut wire = Wire::connect(h).await?;
    wire.parse("bump", BUMP)
        .parse("rows", ROWS)
        .parse("back", "ROLLBACK TO SAVEPOINT s")
        .parse("empty", "");
    expect("prepare", &wire.finish().await?, "1 1 1 1 Z(I)")?;
    expect_query(&mut wire, "BEGIN", "C(BEGIN) Z(T)").await?;
    Ok(wire)
}

/// Inserts a row whose `val` counts how often `bump` ran.
async fn add_counter(h: &Harness, id: i64) -> Result<()> {
    h.lake
        .execute(
            "INSERT INTO pk_items (id, val, label) VALUES ($1, 0, 'portal')",
            &[&id],
        )
        .await
        .with_context(|| format!("insert counter {id}"))?;
    Ok(())
}

async fn expect_counter(h: &Harness, id: i64, expected: i32) -> Result<()> {
    let row = h
        .lake
        .query_one(
            "SELECT CAST(val AS BIGINT) FROM pk_items WHERE id = $1",
            &[&id],
        )
        .await?;
    let val: i64 = row.get(0);
    ensure!(
        val == i64::from(expected),
        "counter {id} is {val}, expected {expected}"
    );
    Ok(())
}

/// `FETCH 1` returns `row`. LakeSoul's command tag differs from PostgreSQL's.
async fn expect_fetch(wire: &mut Wire, cursor: &str, row: i64) -> Result<()> {
    let transcript = query(wire, &format!("FETCH 1 FROM {cursor}")).await?;
    ensure!(
        transcript.starts_with(&format!("T D({row}) C(FETCH "))
            && transcript.ends_with(" Z(T)"),
        "FETCH 1 FROM {cursor}: expected row {row}, got {transcript}"
    );
    Ok(())
}

/// The portal is missing for both messages. Leaves the block failed.
async fn expect_gone(wire: &mut Wire, portal: &str) -> Result<()> {
    let described = wire.describe_portal(portal).finish().await?;
    expect(&format!("Describe {portal:?}"), &described, "E(34000) Z(E)")?;
    let executed = wire.execute(portal, 0).finish().await?;
    expect(&format!("Execute {portal:?}"), &executed, "E(34000) Z(E)")
}

/// The portal has completed: it has no rows and cannot run again. Leaves the
/// block failed.
async fn expect_completed(wire: &mut Wire, portal: &str) -> Result<()> {
    let transcript = wire
        .describe_portal(portal)
        .execute(portal, 0)
        .finish()
        .await?;
    expect(
        &format!("completed {portal:?}"),
        &transcript,
        "n E(55000) Z(E)",
    )
}

async fn expect_slots(h: &Harness, case: &str, expected: f64) -> Result<()> {
    let held = support::scrape_metric(h.metrics_addr, "lakesoul_active_queries", &[])
        .await?
        .context("lakesoul_active_queries is not exported")?;
    ensure!(
        held == expected,
        "{case}: {held} statement slots are held, expected {expected}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_to_savepoint_ends_later_portals() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            only_later_portals_go(h).await?;
            a_later_execute_does_not_end_an_earlier_portal(h).await?;
            a_closed_portal_does_not_come_back(h).await?;
            nested_savepoints_end_their_own_portals(h).await?;
            a_rollback_portal_follows_its_own_binding(h).await
        })
    })
    .await
}

/// Completed, unexecuted, suspended, empty and SQL cursor portals bound after
/// the savepoint are all gone. The ones bound before it keep their progress.
async fn only_later_portals_go(h: &Harness) -> Result<()> {
    for id in 7801..=7804 {
        add_counter(h, id).await?;
    }
    let mut wire = open_block(h).await?;
    let transcript = wire
        .bind("done", "bump", &[7801])
        .execute("done", 0)
        .bind("bound", "bump", &[7802])
        .bind("paged", "rows", &[])
        .execute("paged", 1)
        .finish()
        .await?;
    expect("before", &transcript, "2 C(UPDATE 1) 2 2 D(1) s Z(T)")?;
    let declare = format!("DECLARE earlier CURSOR FOR {ROWS}");
    expect_query(&mut wire, &declare, "C(DECLARE CURSOR) Z(T)").await?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    let transcript = wire
        .bind("done2", "bump", &[7803])
        .execute("done2", 0)
        .bind("bound2", "bump", &[7804])
        .bind("paged2", "rows", &[])
        .execute("paged2", 1)
        .bind("empty2", "empty", &[])
        .execute("empty2", 0)
        .execute("paged", 1)
        .finish()
        .await?;
    expect(
        "after",
        &transcript,
        "2 C(UPDATE 1) 2 2 D(1) s 2 I D(2) s Z(T)",
    )?;
    let declare = format!("DECLARE c CURSOR FOR {ROWS}");
    expect_query(&mut wire, &declare, "C(DECLARE CURSOR) Z(T)").await?;
    expect_fetch(&mut wire, "earlier", 1).await?;
    expect_slots(h, "two suspended portals", 2.0).await?;

    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_slots(h, "after ROLLBACK TO", 1.0).await?;
    for portal in ["done2", "bound2", "paged2", "empty2", "c"] {
        expect_gone(&mut wire, portal).await?;
        // The savepoint stays, so rolling back to it again recovers the block.
        expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    }
    expect_query(&mut wire, "FETCH 1 FROM c", "E(34000) Z(E)").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;

    let transcript = wire.execute("paged", 1).finish().await?;
    expect("the next row", &transcript, "D(3) s Z(T)")?;
    expect_fetch(&mut wire, "earlier", 2).await?;
    expect_completed(&mut wire, "done").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    let transcript = wire.execute("bound", 0).finish().await?;
    expect("still bound", &transcript, "C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_slots(h, "after COMMIT", 0.0).await?;
    for (id, val) in [(7801, 1), (7802, 1), (7803, 0), (7804, 0)] {
        expect_counter(h, id, val).await?;
    }
    Ok(())
}

/// What counts is when a portal was bound. A write that ran after the
/// savepoint is undone, but its portal has still completed.
async fn a_later_execute_does_not_end_an_earlier_portal(h: &Harness) -> Result<()> {
    add_counter(h, 7811).await?;
    let mut wire = open_block(h).await?;
    wire.bind("p", "bump", &[7811]);
    expect("bind", &wire.finish().await?, "2 Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    let transcript = wire.execute("p", 0).finish().await?;
    expect("execute", &transcript, "C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_completed(&mut wire, "p").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_counter(h, 7811, 0).await
}

/// `Close` and a new `Bind` after the savepoint are not undone with it.
async fn a_closed_portal_does_not_come_back(h: &Harness) -> Result<()> {
    add_counter(h, 7821).await?;
    let mut wire = open_block(h).await?;
    wire.bind("closed", "bump", &[7821])
        .bind("reused", "bump", &[7821])
        .execute("reused", 0);
    expect("before", &wire.finish().await?, "2 2 C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    wire.close(b'P', "closed")
        .close(b'P', "reused")
        .bind("reused", "bump", &[7821]);
    expect("after", &wire.finish().await?, "3 3 2 Z(T)")?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    for portal in ["closed", "reused"] {
        expect_gone(&mut wire, portal).await?;
    }
    // The name is free again.
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    wire.bind("reused", "bump", &[7821]).execute("reused", 0);
    expect("rebind", &wire.finish().await?, "2 C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_counter(h, 7821, 2).await
}

/// A duplicate name means the latest savepoint, and `RELEASE` hands its
/// portals to the enclosing one.
async fn nested_savepoints_end_their_own_portals(h: &Harness) -> Result<()> {
    let mut wire = open_block(h).await?;
    for portal in ["outer", "inner"] {
        expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
        wire.bind(portal, "bump", &[7831]);
        expect(portal, &wire.finish().await?, "2 Z(T)")?;
    }
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_gone(&mut wire, "inner").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    let transcript = wire.describe_portal("outer").finish().await?;
    expect("outer", &transcript, "n Z(T)")?;
    expect_query(&mut wire, "RELEASE s", "C(RELEASE) Z(T)").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_gone(&mut wire, "outer").await?;

    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_query(&mut wire, "SAVEPOINT released", "C(SAVEPOINT) Z(T)").await?;
    wire.bind("merged", "bump", &[7831]);
    expect("merged", &wire.finish().await?, "2 Z(T)")?;
    expect_query(&mut wire, "RELEASE released", "C(RELEASE) Z(T)").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_gone(&mut wire, "merged").await?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await
}

/// `ROLLBACK TO` through a portal drops that portal too if it is a later one.
/// An earlier one recovers a failed block and is completed afterwards.
async fn a_rollback_portal_follows_its_own_binding(h: &Harness) -> Result<()> {
    let mut wire = open_block(h).await?;
    wire.bind("before", "back", &[]);
    expect("before", &wire.finish().await?, "2 Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    wire.bind("after", "back", &[]).execute("after", 0);
    expect("after", &wire.finish().await?, "2 C(ROLLBACK) Z(T)")?;
    expect_slots(h, "after the later portal ran", 0.0).await?;
    expect_gone(&mut wire, "after").await?;
    let transcript = wire.execute("before", 0).finish().await?;
    expect("recovery", &transcript, ROLLED_BACK)?;
    expect_completed(&mut wire, "before").await?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_close_ends_protocol_portals() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            close_all_ends_every_other_portal(h).await?;
            close_ends_one_portal(h).await?;
            a_rejected_close_changes_nothing(h).await
        })
    })
    .await
}

/// `CLOSE ALL` reaches portals in every state, also one bound before the
/// block, but not the portal that runs it. Statements stay prepared.
async fn close_all_ends_every_other_portal(h: &Harness) -> Result<()> {
    add_counter(h, 7841).await?;
    for extended in [true, false] {
        let mut wire = Wire::connect(h).await?;
        wire.parse("bump", BUMP)
            .parse("rows", ROWS)
            .bind("old", "bump", &[7841])
            .run("BEGIN")
            .bind("done", "bump", &[7841])
            .execute("done", 0)
            .bind("bound", "bump", &[7841])
            .bind("paged", "rows", &[])
            .execute("paged", 1);
        expect(
            "open",
            &wire.finish().await?,
            "1 1 2 1 2 C(BEGIN) 2 C(UPDATE 1) 2 2 D(1) s Z(T)",
        )?;
        expect_slots(h, "a suspended portal", 1.0).await?;
        if extended {
            wire.parse("all", "CLOSE ALL")
                .bind("all", "all", &[])
                .execute("all", 0);
            let transcript = wire.finish().await?;
            expect("CLOSE ALL", &transcript, "1 2 C(CLOSE CURSOR) Z(T)")?;
            expect_slots(h, "after CLOSE ALL", 0.0).await?;
            expect_completed(&mut wire, "all").await?;
        } else {
            expect_query(&mut wire, "CLOSE ALL", "C(CLOSE CURSOR) Z(T)").await?;
            expect_slots(h, "after CLOSE ALL", 0.0).await?;
        }
        for portal in ["old", "done", "bound", "paged"] {
            expect_gone(&mut wire, portal).await?;
        }
        expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await?;
        wire.bind("", "rows", &[]).execute("", 1);
        expect("prepared", &wire.finish().await?, "2 D(1) s Z(I)")?;
    }
    expect_counter(h, 7841, 0).await
}

/// `CLOSE name` closes a completed and a suspended portal, and the name can be
/// bound again. A portal cannot close itself. `Close` ends an SQL cursor.
async fn close_ends_one_portal(h: &Harness) -> Result<()> {
    add_counter(h, 7842).await?;
    let mut wire = open_block(h).await?;
    wire.bind("done", "bump", &[7842])
        .execute("done", 0)
        .bind("paged", "rows", &[])
        .execute("paged", 1);
    let transcript = wire.finish().await?;
    expect("open", &transcript, "2 C(UPDATE 1) 2 D(1) s Z(T)")?;
    expect_query(&mut wire, "CLOSE done", "C(CLOSE CURSOR) Z(T)").await?;
    expect_slots(h, "the other portal is open", 1.0).await?;
    expect_query(&mut wire, "CLOSE paged", "C(CLOSE CURSOR) Z(T)").await?;
    expect_slots(h, "both are closed", 0.0).await?;
    wire.bind("done", "bump", &[7842]).execute("done", 0);
    expect("rebind", &wire.finish().await?, "2 C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    expect_gone(&mut wire, "paged").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;

    let declare = format!("DECLARE c CURSOR FOR {ROWS}");
    expect_query(&mut wire, &declare, "C(DECLARE CURSOR) Z(T)").await?;
    expect("Close", &wire.close(b'P', "c").finish().await?, "3 Z(T)")?;
    expect_query(&mut wire, "FETCH 1 FROM c", "E(34000) Z(E)").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;

    wire.parse("self", "CLOSE me")
        .bind("me", "self", &[])
        .execute("me", 0);
    expect("CLOSE me", &wire.finish().await?, "1 2 E(24000) Z(E)")?;
    expect_slots(h, "after the failed CLOSE", 0.0).await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_counter(h, 7842, 2).await
}

/// A failed block refuses `CLOSE` before it closes anything.
async fn a_rejected_close_changes_nothing(h: &Harness) -> Result<()> {
    add_counter(h, 7843).await?;
    let mut wire = open_block(h).await?;
    wire.bind("done", "bump", &[7843])
        .execute("done", 0)
        .bind("paged", "rows", &[])
        .execute("paged", 1);
    let transcript = wire.finish().await?;
    expect("open", &transcript, "2 C(UPDATE 1) 2 D(1) s Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    let failing = "SELECT missing_column FROM pk_items";
    expect_query(&mut wire, failing, "E(42703) Z(E)").await?;
    for close in ["CLOSE done", "CLOSE paged", "CLOSE ALL"] {
        expect_query(&mut wire, close, "E(25P02) Z(E)").await?;
    }
    expect_slots(h, "after the refused CLOSE", 1.0).await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    let transcript = wire.execute("paged", 1).finish().await?;
    expect("the next row", &transcript, "D(2) s Z(T)")?;
    expect_completed(&mut wire, "done").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_counter(h, 7843, 1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unnamed_portal_survives_sync_in_a_block() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            sync_keeps_the_unnamed_portal_of_a_block(h).await?;
            a_failed_bind_keeps_the_unnamed_portal(h).await?;
            only_a_statement_replaces_the_unnamed_portal(h).await?;
            empty_statements_can_run_again(h).await
        })
    })
    .await
}

async fn sync_keeps_the_unnamed_portal_of_a_block(h: &Harness) -> Result<()> {
    add_counter(h, 7851).await?;
    let mut wire = open_block(h).await?;
    wire.bind("", "bump", &[7851]);
    expect("bind", &wire.finish().await?, "2 Z(T)")?;
    let transcript = wire.execute("", 0).finish().await?;
    expect("after Sync", &transcript, "C(UPDATE 1) Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    // The simple query took the unnamed portal's place.
    expect_gone(&mut wire, "").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    wire.bind("", "bump", &[7851]).execute("", 0);
    expect("again", &wire.finish().await?, "2 C(UPDATE 1) Z(T)")?;
    expect_completed(&mut wire, "").await?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_counter(h, 7851, 1).await?;

    let mut wire = open_block(h).await?;
    wire.bind("", "rows", &[]).execute("", 1);
    expect("page", &wire.finish().await?, "2 D(1) s Z(T)")?;
    let transcript = wire.execute("", 1).finish().await?;
    expect("next page", &transcript, "D(2) s Z(T)")?;
    wire.bind("", "rows", &[]).execute("", 1);
    expect("fresh Bind", &wire.finish().await?, "2 D(1) s Z(T)")?;
    expect_slots(h, "one suspended portal", 1.0).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await?;
    expect_slots(h, "after COMMIT", 0.0).await?;

    // Without an explicit block, `Sync` still ends it.
    wire.bind("", "rows", &[]).execute("", 1);
    expect("no block", &wire.finish().await?, "2 D(1) s Z(I)")?;
    expect_slots(h, "no block", 0.0).await?;
    let transcript = wire.execute("", 1).finish().await?;
    expect("no block", &transcript, "E(34000) Z(I)")
}

/// A `Bind` that fails replaces nothing, and a failed block keeps its portals
/// for the time after its recovery.
async fn a_failed_bind_keeps_the_unnamed_portal(h: &Harness) -> Result<()> {
    let mut wire = open_block(h).await?;
    wire.parse("savepoint", "SAVEPOINT s")
        .bind("", "rows", &[])
        .execute("", 1)
        .bind("back", "back", &[])
        .bind("savepoint", "savepoint", &[])
        .execute("savepoint", 0);
    let transcript = wire.finish().await?;
    expect("open", &transcript, "1 2 D(1) s 2 2 C(SAVEPOINT) Z(T)")?;
    let transcript = wire.bind("", "missing", &[]).finish().await?;
    expect("Bind", &transcript, "E(26000) Z(E)")?;
    let transcript = wire.execute("back", 0).finish().await?;
    expect("recovery", &transcript, ROLLED_BACK)?;
    let transcript = wire.execute("", 1).finish().await?;
    expect("the next row", &transcript, "D(2) s Z(T)")?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await
}

/// A `Query` without a statement, such as a driver's ping, runs nothing in the
/// unnamed portal's place.
async fn only_a_statement_replaces_the_unnamed_portal(h: &Harness) -> Result<()> {
    let mut wire = open_block(h).await?;
    wire.bind("", "rows", &[]).execute("", 1);
    expect("page", &wire.finish().await?, "2 D(1) s Z(T)")?;
    for (row, sql) in [
        (2, ""),
        (3, " ; "),
        (4, "-- ping"),
        (5, "/* a /* b */ */; -- c"),
    ] {
        expect_query(&mut wire, sql, "I Z(T)").await?;
        let transcript = wire.execute("", 1).finish().await?;
        expect(sql, &transcript, &format!("D({row}) s Z(T)"))?;
    }
    expect_query(&mut wire, "SELECT 1", "T D(1) C(SELECT 1) Z(T)").await?;
    expect_slots(h, "after a statement", 0.0).await?;
    expect_gone(&mut wire, "").await?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await
}

/// An empty query is not a completed command, also if it is only a comment.
async fn empty_statements_can_run_again(h: &Harness) -> Result<()> {
    let mut wire = open_block(h).await?;
    wire.parse("comment", "-- nothing");
    expect("parse", &wire.finish().await?, "1 Z(T)")?;
    for statement in ["empty", "comment"] {
        wire.bind("e", statement, &[]).execute("e", 0);
        expect(statement, &wire.finish().await?, "2 I Z(T)")?;
        let transcript = wire.execute("e", 0).finish().await?;
        expect(statement, &transcript, "I Z(T)")?;
        expect_slots(h, statement, 0.0).await?;
        wire.close(b'P', "e");
        expect(statement, &wire.finish().await?, "3 Z(T)")?;
    }
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_deallocate_clears_prepared_statements() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            deallocate_all_clears_named_statements_only(h).await?;
            deallocate_named_matches_postgres_identifiers(h).await?;
            deallocate_in_transactions_and_discard(h).await
        })
    })
    .await
}

/// `DEALLOCATE ALL` drops every named statement (including empty ones and the
/// statement running it) over simple and extended protocol, while keeping the
/// unnamed statement and open portals alive.
async fn deallocate_all_clears_named_statements_only(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.parse("", "SELECT 1")
        .parse("rows", ROWS)
        .parse("empty", "")
        .parse("d_all", "DEALLOCATE ALL");
    expect("prepare", &wire.finish().await?, "1 1 1 1 Z(I)")?;

    expect_query(&mut wire, "BEGIN", "C(BEGIN) Z(T)").await?;
    wire.bind("paged", "rows", &[]).execute("paged", 1);
    expect("open portal", &wire.finish().await?, "2 D(1) s Z(T)")?;
    expect_slots(h, "before extended DEALLOCATE ALL", 1.0).await?;

    wire.bind("run", "d_all", &[]).execute("run", 0);
    expect(
        "extended DEALLOCATE ALL",
        &wire.finish().await?,
        "2 C(DEALLOCATE ALL) Z(T)",
    )?;
    expect_slots(h, "portal still suspended", 1.0).await?;
    expect(
        "unnamed statement survives",
        &wire.describe_statement("").finish().await?,
        "t T Z(T)",
    )?;
    expect(
        "open portal keeps fetching",
        &wire.execute("paged", 1).finish().await?,
        "D(2) s Z(T)",
    )?;
    for statement in ["rows", "empty", "d_all"] {
        expect(
            &format!("Describe {statement:?}"),
            &wire.describe_statement(statement).finish().await?,
            "E(26000) Z(E)",
        )?;
        expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await?;
        expect(
            &format!("Bind {statement:?} after ROLLBACK"),
            &wire.bind("", statement, &[]).finish().await?,
            "E(26000) Z(I)",
        )?;
        if statement != "d_all" {
            expect_query(&mut wire, "BEGIN", "C(BEGIN) Z(T)").await?;
        }
    }
    expect_slots(h, "after ROLLBACK", 0.0).await?;

    wire.parse("s1", "SELECT 1").parse("s2", "SELECT 2");
    expect("reprepare", &wire.finish().await?, "1 1 Z(I)")?;
    expect_query(
        &mut wire,
        "DEALLOCATE PREPARE ALL",
        "C(DEALLOCATE ALL) Z(I)",
    )
    .await?;
    for statement in ["s1", "s2"] {
        expect(
            &format!("after DEALLOCATE PREPARE ALL {statement:?}"),
            &wire.bind("", statement, &[]).finish().await?,
            "E(26000) Z(I)",
        )?;
    }
    Ok(())
}

/// `DEALLOCATE name` removes only that statement, folds unquoted names, keeps
/// quoted case, treats `"ALL"` as a name and reports `26000` when missing.
async fn deallocate_named_matches_postgres_identifiers(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.parse("s1", "SELECT 1")
        .parse("Mixed", "SELECT 2")
        .parse("ALL", "SELECT 3")
        .parse("keep", "SELECT 4");
    expect("prepare", &wire.finish().await?, "1 1 1 1 Z(I)")?;

    expect_query(&mut wire, "DEALLOCATE S1", "C(DEALLOCATE) Z(I)").await?;
    expect(
        "s1 gone",
        &wire.bind("", "s1", &[]).finish().await?,
        "E(26000) Z(I)",
    )?;
    expect_query(&mut wire, "DEALLOCATE Mixed", "E(26000) Z(I)").await?;
    expect_query(
        &mut wire,
        "DEALLOCATE PREPARE \"Mixed\"",
        "C(DEALLOCATE) Z(I)",
    )
    .await?;
    expect(
        "Mixed gone",
        &wire.bind("", "Mixed", &[]).finish().await?,
        "E(26000) Z(I)",
    )?;
    expect_query(&mut wire, "DEALLOCATE \"ALL\"", "C(DEALLOCATE) Z(I)").await?;
    expect(
        "quoted ALL gone",
        &wire.bind("", "ALL", &[]).finish().await?,
        "E(26000) Z(I)",
    )?;
    expect_query(&mut wire, "DEALLOCATE \"ALL\"", "E(26000) Z(I)").await?;
    wire.bind("", "keep", &[]).execute("", 0);
    expect(
        "unrelated statement stays",
        &wire.finish().await?,
        "2 D(4) C(SELECT 1) Z(I)",
    )?;
    expect_query(&mut wire, "DEALLOCATE ALL", "C(DEALLOCATE ALL) Z(I)").await
}

/// `DEALLOCATE` runs in read-only blocks and is rejected in failed blocks
/// without clearing statements; `DISCARD ALL` also clears named statements.
async fn deallocate_in_transactions_and_discard(h: &Harness) -> Result<()> {
    let mut wire = Wire::connect(h).await?;
    wire.parse("ro", "SELECT 1");
    expect("prepare ro", &wire.finish().await?, "1 Z(I)")?;
    expect_query(&mut wire, "BEGIN READ ONLY", "C(BEGIN) Z(T)").await?;
    expect_query(&mut wire, "DEALLOCATE ALL", "C(DEALLOCATE ALL) Z(T)").await?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await?;
    expect(
        "non-transactional deallocate survives rollback",
        &wire.bind("", "ro", &[]).finish().await?,
        "E(26000) Z(I)",
    )?;

    wire.parse("keep", "SELECT 1")
        .parse("d_ext", "DEALLOCATE ALL");
    expect("prepare failed-tx", &wire.finish().await?, "1 1 Z(I)")?;
    expect_query(&mut wire, "BEGIN", "C(BEGIN) Z(T)").await?;
    expect_query(&mut wire, "SAVEPOINT s", "C(SAVEPOINT) Z(T)").await?;
    expect_query(
        &mut wire,
        "SELECT missing_column FROM pk_items",
        "E(42703) Z(E)",
    )
    .await?;
    for sql in ["DEALLOCATE ALL", "DEALLOCATE keep"] {
        expect_query(&mut wire, sql, "E(25P02) Z(E)").await?;
    }
    wire.bind("", "d_ext", &[]).execute("", 0);
    expect(
        "extended DEALLOCATE in failed block",
        &wire.finish().await?,
        "2 E(25P02) Z(E)",
    )?;
    expect_query(&mut wire, "ROLLBACK TO s", ROLLED_BACK).await?;
    wire.bind("", "keep", &[]).execute("", 0);
    expect(
        "statement kept after refused DEALLOCATE",
        &wire.finish().await?,
        "2 D(1) C(SELECT 1) Z(T)",
    )?;
    expect_query(&mut wire, "ROLLBACK", "C(ROLLBACK) Z(I)").await?;

    wire.parse("", "SELECT 1")
        .parse("disc", "SELECT 2")
        .parse("d_disc", "DISCARD ALL");
    expect("prepare discard", &wire.finish().await?, "1 1 1 Z(I)")?;
    wire.bind("", "d_disc", &[]).execute("", 0);
    expect(
        "DISCARD ALL",
        &wire.finish().await?,
        "2 C(DISCARD ALL) Z(I)",
    )?;
    for statement in ["disc", "d_disc"] {
        expect(
            &format!("after DISCARD ALL {statement:?}"),
            &wire.describe_statement(statement).finish().await?,
            "E(26000) Z(I)",
        )?;
    }
    expect(
        "unnamed survives extended DISCARD ALL",
        &wire.describe_statement("").finish().await?,
        "t T Z(I)",
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_table_function_survives_replan() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            standalone_table_function_matches_postgres(h).await?;
            savepoint_rollback_pages_table_function_matches_postgres(h).await
        })
    })
    .await
}

fn int_rows(rows: &[Row]) -> Result<Vec<i64>> {
    rows.iter()
        .map(|row| match *row.columns()[0].type_() {
            Type::INT4 => Ok(i64::from(row.get::<_, i32>(0))),
            Type::INT8 => Ok(row.get::<_, i64>(0)),
            ref other => bail!("unexpected column type {other}"),
        })
        .collect()
}

/// A named prepared `generate_series` statement works on its first Execute
/// with and without an intervening `SET` that forces replanning, and a second
/// Bind/Execute of the same statement returns the same rows as PostgreSQL 18.
async fn standalone_table_function_matches_postgres(h: &Harness) -> Result<()> {
    const SERIES: &str = "SELECT * FROM generate_series(1, 3)";

    async fn run_client(client: &Client, with_set: bool) -> Result<(Vec<i64>, Vec<i64>)> {
        let stmt = client.prepare(SERIES).await?;
        if with_set {
            client.simple_query("SET statement_timeout = '60s'").await?;
        }
        let first = int_rows(&client.query(&stmt, &[]).await?)?;
        let second = int_rows(&client.query(&stmt, &[]).await?)?;
        Ok((first, second))
    }

    for with_set in [false, true] {
        let lake = h.connect_lake().await?;
        let reference = h.connect_reference().await?;
        let lake_rows = run_client(&lake, with_set).await?;
        let ref_rows = run_client(&reference, with_set).await?;
        ensure!(
            lake_rows == ref_rows && lake_rows == (vec![1, 2, 3], vec![1, 2, 3]),
            "with_set={with_set}: lake={lake_rows:?}, pg18={ref_rows:?}"
        );

        let mut wire = Wire::connect(h).await?;
        wire.parse("s", SERIES);
        expect("parse", &wire.finish().await?, "1 Z(I)")?;
        if with_set {
            expect_query(&mut wire, "SET statement_timeout = '60s'", "C(SET) Z(I)")
                .await?;
        }
        for (label, portal) in [("first execute", "p"), ("second execute", "p2")] {
            wire.bind(portal, "s", &[]).execute(portal, 0);
            expect(
                &format!("with_set={with_set} {label}"),
                &wire.finish().await?,
                "2 D(1) D(2) D(3) C(SELECT 3) Z(I)",
            )?;
        }
        expect_slots(h, &format!("standalone with_set={with_set}"), 0.0).await?;
    }
    Ok(())
}

/// `BEGIN` -> Parse -> `SAVEPOINT` -> `ROLLBACK TO` -> Bind -> one-row
/// Execute fetches all rows without duplicates or omissions, keeps the
/// transaction usable, and leaves an already-suspended portal undisturbed if
/// another `SET` arrives mid-fetch.
async fn savepoint_rollback_pages_table_function_matches_postgres(
    h: &Harness,
) -> Result<()> {
    const SERIES: &str = "SELECT * FROM generate_series(1, 3)";

    async fn run_paged(client: &mut Client) -> Result<(Vec<Vec<i64>>, i64)> {
        let mut tx = client.transaction().await?;
        let stmt = tx.prepare(SERIES).await?;
        let sp = tx.savepoint("sp").await?;
        sp.rollback().await?;
        let portal = tx.bind(&stmt, &[]).await?;
        let page1 = int_rows(&tx.query_portal(&portal, 1).await?)?;
        let page2 = int_rows(&tx.query_portal(&portal, 1).await?)?;
        let rest = int_rows(&tx.query_portal(&portal, 0).await?)?;
        let probe = int_rows(&tx.query("SELECT 1", &[]).await?)?;
        ensure!(probe.len() == 1, "expected one probe row, got {probe:?}");
        tx.commit().await?;
        Ok((vec![page1, page2, rest], probe[0]))
    }

    let mut lake = h.connect_lake().await?;
    let mut reference = h.connect_reference().await?;
    let lake_result = run_paged(&mut lake).await?;
    let ref_result = run_paged(&mut reference).await?;
    ensure!(
        lake_result == ref_result && lake_result == (vec![vec![1], vec![2], vec![3]], 1),
        "savepoint paged: lake={lake_result:?}, pg18={ref_result:?}"
    );

    let mut wire = Wire::connect(h).await?;
    expect_query(&mut wire, "BEGIN", "C(BEGIN) Z(T)").await?;
    wire.parse("s", SERIES);
    expect("parse", &wire.finish().await?, "1 Z(T)")?;
    expect_query(&mut wire, "SAVEPOINT sp", "C(SAVEPOINT) Z(T)").await?;
    expect_query(&mut wire, "ROLLBACK TO sp", ROLLED_BACK).await?;
    wire.bind("p", "s", &[]).execute("p", 1);
    expect(
        "first page after ROLLBACK TO",
        &wire.finish().await?,
        "2 D(1) s Z(T)",
    )?;
    expect_slots(h, "first page suspended", 1.0).await?;
    expect(
        "second page",
        &wire.execute("p", 1).finish().await?,
        "D(2) s Z(T)",
    )?;
    expect(
        "final page",
        &wire.execute("p", 0).finish().await?,
        "D(3) C(SELECT 1) Z(T)",
    )?;
    expect_slots(h, "after draining first portal", 0.0).await?;
    expect_query(&mut wire, "SELECT 1", "T D(1) C(SELECT 1) Z(T)").await?;

    // A `SET` while a portal is already suspended must not replan or restart it.
    wire.bind("p2", "s", &[]).execute("p2", 1);
    expect(
        "start second portal",
        &wire.finish().await?,
        "2 D(1) s Z(T)",
    )?;
    expect_query(&mut wire, "SET statement_timeout = '60s'", "C(SET) Z(T)").await?;
    expect(
        "resume after SET",
        &wire.execute("p2", 1).finish().await?,
        "D(2) s Z(T)",
    )?;
    expect(
        "drain after SET",
        &wire.execute("p2", 0).finish().await?,
        "D(3) C(SELECT 1) Z(T)",
    )?;
    expect_slots(h, "after draining second portal", 0.0).await?;
    expect_query(&mut wire, "COMMIT", "C(COMMIT) Z(I)").await
}
