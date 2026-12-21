// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Autocommit DDL on one name racing other DDL or a write.
//!
//! - **CREATE vs CREATE:** A is held after it inserted the table's name row
//!   and before it commits. B's CREATE of the same name must wait on that row
//!   and then answer `42P07`; A's table is the one that exists.
//! - **DROP vs DROP:** A is held after it locked the table row. B's DROP must
//!   wait and then answer `42P01`; with `IF EXISTS` it succeeds. No row of
//!   the old id is left.
//! - **Recreate during a write:** writer A is held after its files are
//!   written and before its publication share-locks the table row. B drops
//!   the table and creates the same name, which reuses the path. Released, A
//!   must find its table gone (`42P01`), delete its files, and leave the new
//!   table untouched. A runs on a coordinator whose metadata passes through a
//!   [`MetadataProxy`], held at the `Parse` of the share-lock query.
//!
//! B runs on an independent peer coordinator and on another connection of
//! A's coordinator.

use std::collections::BTreeSet;

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio_postgres::Client;

use crate::metadata_faults::{MetadataProxy, ProxiedPeer, WriterGate};
use crate::support::{self, Harness, IdentityRows};
use crate::write_race::Peer;

/// The share lock a publication takes on its table row, by original id.
const LOCK_TABLE_ROW: &str = "from table_info where table_id = $1::TEXT for share";

/// A write that recreating its table must not reach.
struct Write {
    name: &'static str,
    ddl: &'static str,
    seed: &'static str,
    sql: &'static str,
}

const WRITES: &[Write] = &[
    Write {
        name: "pk_insert",
        ddl: "(id BIGINT PRIMARY KEY, val BIGINT)",
        seed: "INSERT INTO {t} VALUES (0, 0)",
        sql: "INSERT INTO {t} VALUES (1, 1)",
    },
    Write {
        name: "update",
        ddl: "(id BIGINT PRIMARY KEY, val BIGINT)",
        seed: "INSERT INTO {t} VALUES (0, 0)",
        sql: "UPDATE {t} SET val = 5 WHERE id = 0",
    },
    Write {
        name: "append",
        ddl: "(id BIGINT, val BIGINT)",
        seed: "INSERT INTO {t} VALUES (0, 0)",
        sql: "INSERT INTO {t} VALUES (1, 1)",
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_races() -> Result<()> {
    support::run_exclusive_suite(|h| Box::pin(run(h))).await
}

async fn run(h: &Harness) -> Result<()> {
    // Every table a peer must know exists before the peers start.
    for peer in Peer::ALL {
        for if_exists in [false, true] {
            let t = drop_table(peer, if_exists);
            h.lake
                .batch_execute(&format!("CREATE TABLE {t} (id BIGINT)"))
                .await?;
        }
        for write in WRITES {
            let t = recreate_table(write, peer);
            h.lake
                .batch_execute(&format!("CREATE TABLE {t} {}", write.ddl))
                .await?;
            h.lake.batch_execute(&write.seed.replace("{t}", &t)).await?;
        }
    }
    let coordinator = h.connect_peer_coordinator().await?;
    let connection = h.connect_lake().await?;
    let proxied = ProxiedPeer::start(h).await?;

    let mut defects = Vec::new();
    let mut report = |name: String, result: Result<()>| match &result {
        Ok(()) => eprintln!("PASS case={name}"),
        Err(error) => {
            eprintln!("DEFECT case={name}: {error:#}");
            defects.push(format!("{name}: {error:#}"));
        }
    };
    for peer in Peer::ALL {
        let b = match peer {
            Peer::Coordinator => &coordinator,
            Peer::Connection => &connection,
        };
        report(
            format!("create-vs-create peer={peer:?}"),
            create_vs_create(h, b, peer).await,
        );
        for if_exists in [false, true] {
            report(
                format!("drop-vs-drop if_exists={if_exists} peer={peer:?}"),
                drop_vs_drop(h, b, peer, if_exists).await,
            );
        }
        // A runs on the proxied coordinator; B on another coordinator or on
        // A's own.
        let b = match peer {
            Peer::Coordinator => &h.lake,
            Peer::Connection => &proxied.other,
        };
        for write in WRITES {
            report(
                format!("recreate-during-{} peer={peer:?}", write.name),
                recreate_during_write(h, &proxied.proxy, &proxied.writer, b, write, peer)
                    .await,
            );
        }
    }
    ensure!(
        defects.is_empty(),
        "DDL races broke their contract: {defects:?}"
    );
    Ok(())
}

fn drop_table(peer: Peer, if_exists: bool) -> String {
    format!(
        "ddl_drop_{}{}",
        peer.suffix(),
        if if_exists { "_if" } else { "" }
    )
}

fn recreate_table(write: &Write, peer: Peer) -> String {
    format!("ddl_recreate_{}_{}", write.name, peer.suffix())
}

fn sqlstate<T>(result: &Result<T, tokio_postgres::Error>) -> Option<String> {
    result
        .as_ref()
        .err()
        .and_then(|error| error.code())
        .map(|code| code.code().to_owned())
}

/// Wait until the gate holds A, then until B waits on A's metadata backend.
async fn hold_a_then_block_b<A, B>(
    h: &Harness,
    gate: &WriterGate<'_>,
    a: &mut std::pin::Pin<&mut A>,
    b: &mut std::pin::Pin<&mut B>,
) -> Result<()>
where
    A: std::future::Future<Output = Result<u64, tokio_postgres::Error>>,
    B: std::future::Future<Output = Result<u64, tokio_postgres::Error>>,
{
    tokio::select! {
        result = a.as_mut() => bail!("A finished before the gate: {result:?}"),
        held = gate.held() => held.context("A never reached the gate")?,
    }
    let holder = gate.held_backend().await?;
    tokio::select! {
        result = a.as_mut() => bail!("A finished while held: {result:?}"),
        result = b.as_mut() => bail!("B finished while A was held: {result:?}"),
        waiting = h.wait_for_metadata_blocker(holder) => waiting.context("B never waited for A")?,
    }
    Ok(())
}

async fn create_vs_create(h: &Harness, b: &Client, peer: Peer) -> Result<()> {
    let t = format!("ddl_create_{}", peer.suffix());
    let mut gate = WriterGate::hold_create(h, &h.lake_namespace, &t).await?;
    let (a_sql, b_sql) = (
        format!("CREATE TABLE {t} (id BIGINT)"),
        format!("CREATE TABLE {t} (id BIGINT, extra BIGINT)"),
    );
    let a = h.lake.execute(&a_sql, &[]);
    tokio::pin!(a);
    let other = b.execute(&b_sql, &[]);
    tokio::pin!(other);
    let barrier = hold_a_then_block_b(h, &gate, &mut a, &mut other).await;
    let released = gate.release().await;
    let results = if barrier.is_ok() && released.is_ok() {
        Some(tokio::join!(&mut a, &mut other))
    } else {
        None
    };
    gate.remove().await?;
    released?;
    barrier?;
    let (a, other) = results.ok_or_else(|| anyhow!("not awaited"))?;
    ensure!(a.is_ok(), "A's CREATE failed: {a:?}");
    ensure!(
        sqlstate(&other).as_deref() == Some("42P07"),
        "B's CREATE must answer 42P07, got {other:?}"
    );
    let rows: i64 = h
        .reference
        .query_one(
            "SELECT (SELECT count(*) FROM public.table_info WHERE table_namespace = $1 AND table_name = $2) \
                  + (SELECT count(*) FROM public.table_name_id WHERE table_namespace = $1 AND table_name = $2)",
            &[&h.lake_namespace, &t],
        )
        .await?
        .get(0);
    ensure!(
        rows == 2,
        "one table_info and one name row must exist, got {rows}"
    );
    let identity = h.table_identity(&t).await?;
    ensure!(
        h.identity_rows(&identity).await? == IdentityRows::REGISTERED,
        "the surviving table must own exactly its own rows"
    );
    // A's definition won: the table has exactly A's column, not B's extra.
    let statement = h
        .lake
        .prepare(&format!("SELECT * FROM {t}"))
        .await
        .context("describe the surviving table")?;
    let columns: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
    ensure!(
        columns == ["id"],
        "the surviving table must have A's columns [id], got {columns:?}"
    );
    h.lake.batch_execute(&format!("DROP TABLE {t}")).await?;
    h.assert_dropped(&identity).await
}

async fn drop_vs_drop(
    h: &Harness,
    b: &Client,
    peer: Peer,
    if_exists: bool,
) -> Result<()> {
    let t = drop_table(peer, if_exists);
    let identity = h.table_identity(&t).await?;
    let mut gate = WriterGate::hold_drop(h, &identity.table_id).await?;
    let a_sql = format!("DROP TABLE {t}");
    let a = h.lake.execute(&a_sql, &[]);
    tokio::pin!(a);
    let second = if if_exists {
        format!("DROP TABLE IF EXISTS {t}")
    } else {
        format!("DROP TABLE {t}")
    };
    let other = b.execute(&second, &[]);
    tokio::pin!(other);
    let barrier = hold_a_then_block_b(h, &gate, &mut a, &mut other).await;
    let released = gate.release().await;
    let results = if barrier.is_ok() && released.is_ok() {
        Some(tokio::join!(&mut a, &mut other))
    } else {
        None
    };
    gate.remove().await?;
    released?;
    barrier?;
    let (a, other) = results.ok_or_else(|| anyhow!("not awaited"))?;
    ensure!(a.is_ok(), "A's DROP failed: {a:?}");
    if if_exists {
        ensure!(
            other.is_ok(),
            "B's DROP IF EXISTS must succeed, got {other:?}"
        );
    } else {
        ensure!(
            sqlstate(&other).as_deref() == Some("42P01"),
            "B's DROP must answer 42P01, got {other:?}"
        );
    }
    h.assert_dropped(&identity).await
}

async fn recreate_during_write(
    h: &Harness,
    proxy: &MetadataProxy,
    writer: &Client,
    b: &Client,
    write: &Write,
    peer: Peer,
) -> Result<()> {
    let t = recreate_table(write, peer);
    let old = h.table_identity(&t).await?;
    let baseline = h.table_baseline(&old).await?;
    // B only drops and recreates an empty table, so the files under the
    // reused path must end exactly as they are now.
    let before = h.table_file_bytes(&t).await?;
    let hold = proxy.hold_statement(LOCK_TABLE_ROW).await;
    let a_sql = write.sql.replace("{t}", &t);
    let a = writer.execute(&a_sql, &[]);
    tokio::pin!(a);
    let mut finished_early = false;
    let written = async {
        tokio::select! {
            result = &mut a => {
                finished_early = true;
                bail!("the write finished before its hold: {result:?}")
            }
            held = hold.held() => held?,
        }
        let written = h.files_since(&baseline).await?;
        ensure!(
            !written.is_empty(),
            "the write was held before it wrote a file"
        );
        b.batch_execute(&format!("DROP TABLE {t}"))
            .await
            .context("B's DROP")?;
        b.batch_execute(&format!("CREATE TABLE {t} {}", write.ddl))
            .await
            .context("B's CREATE")?;
        Ok::<_, anyhow::Error>(written)
    }
    .await;
    hold.release();
    // A write that finished before its hold was polled to completion above;
    // it must not be polled again.
    let result = if finished_early { None } else { Some(a.await) };
    drop(hold);
    let written: BTreeSet<String> = written?;
    let result = result.context("the write was not awaited")?;
    ensure!(
        sqlstate(&result).as_deref() == Some("42P01"),
        "the write must find its table gone (42P01), got {result:?}"
    );
    h.assert_dropped(&old).await?;
    let new = h.table_identity(&t).await?;
    ensure!(
        new.table_id != old.table_id && new.table_path == old.table_path,
        "the recreated table must reuse the path under a new id"
    );
    ensure!(
        h.identity_rows(&new).await? == IdentityRows::REGISTERED,
        "the recreated table must have no partition or commit row"
    );
    let count: i64 = h
        .lake
        .query_one(&format!("SELECT count(*) FROM {t}"), &[])
        .await?
        .get(0);
    ensure!(
        count == 0,
        "the recreated table must be empty, got {count} rows"
    );
    let after = h.table_file_bytes(&t).await?;
    ensure!(
        after == before,
        "the files under the reused path changed: left {:?}, missing {:?}, \
         rewritten {:?} (the aborted write staged {written:?})",
        after
            .keys()
            .filter(|path| !before.contains_key(*path))
            .collect::<Vec<_>>(),
        before
            .keys()
            .filter(|path| !after.contains_key(*path))
            .collect::<Vec<_>>(),
        before
            .iter()
            .filter(|(path, bytes)| after.get(*path).is_some_and(|now| now != *bytes))
            .map(|(path, _)| path)
            .collect::<Vec<_>>()
    );
    Ok(())
}
