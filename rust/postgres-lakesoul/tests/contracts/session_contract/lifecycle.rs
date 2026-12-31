// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Clients that are interrupted, stop reading or vanish, over real sockets.
//!
//! The deadlines and slots of a single statement have unit tests in
//! `src/server/tests.rs`. This suite covers what they cannot see: repeated
//! interruptions against one server process, the files a dropped write leaves
//! in the warehouse, and whether peers can still use every slot afterwards.
//!
//! Each interruption is followed by a check that the server's own gauges are
//! back at zero, so one leaked slot, block or staged file fails the cycle that
//! leaked it.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, CopyInSink, NoTls, SimpleQueryMessage};

use super::common::ensure_sqlstate;
use crate::pipeline_wire::{self, Wire};
use crate::support::{self, Harness, scrape_metric};

/// Repetitions of every interruption.
const CYCLES: i64 = 3;
/// The harness server's `--max-connections`.
const MAX_CONNECTIONS: usize = 16;
/// The harness server's `--max-queries-per-user`.
const MAX_QUERIES: usize = 16;
/// Fails a resource that is never released, instead of hanging the suite.
const RELEASE_LIMIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(10);

const TABLE: &str = "interrupted";
/// Ids from here on belong to writes that must never be published.
const UNPUBLISHED: i64 = 1_000;
const SERIES: &str = "SELECT v FROM generate_series(1, 100000) AS t(v)";
/// About 64 MB: more than the sockets hold, so a client that stops reading
/// always leaves the server with rows to send.
const LARGE_RESULT: &str = "SELECT repeat('x', 4096) AS v FROM generate_series(1, 16000)";
/// Long enough to start a `COPY` on a loaded machine.
const COPY_TIMEOUT: Duration = Duration::from_secs(1);

type Files = BTreeSet<PathBuf>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_clients_release_their_resources() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            create_table(h).await?;
            for cycle in 0..CYCLES {
                interrupt_copy(h, cycle).await?;
                interrupt_paging(h).await?;
                interrupt_stalled_reader(h).await?;
                ensure_committed_rows(h, cycle).await?;
            }
            every_connection_slot_is_free(h).await
        })
    })
    .await
}

/// A statement that waits for its client holds one slot, and only that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_statements_hold_one_slot_each() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            create_table(h).await?;
            copy_in_the_last_slot(h).await
        })
    })
    .await
}

/// PostgreSQL reports a cancel or `statement_timeout` at the next frame of a
/// `COPY`, not when its data ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_copies_stop_at_the_next_frame() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            create_table(h).await?;
            let mut published = Vec::new();
            for interruption in [Interruption::Cancel, Interruption::Timeout] {
                fail_and_recover(h, interruption, &mut published).await?;
            }
            for protocol in Protocol::BOTH {
                vanish_after_cancel(h, protocol).await?;
            }
            ensure_ids(h, &published).await
        })
    })
    .await
}

async fn create_table(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(&format!("CREATE TABLE {TABLE} (id BIGINT, label TEXT)"))
        .await
        .context("create the table")
}

/// How a client starts its `COPY`.
#[derive(Clone, Copy, Debug)]
enum Protocol {
    Simple,
    Extended,
}

impl Protocol {
    const BOTH: [Self; 2] = [Self::Simple, Self::Extended];

    async fn start_copy(self, wire: &mut Wire) -> Result<()> {
        let copy = format!("COPY {TABLE} FROM STDIN");
        let (request, answer) = match self {
            Self::Simple => (wire.query(&copy), "G"),
            Self::Extended => (wire.run(&copy), "1 2 G"),
        };
        request.send().await?;
        let frames = answer.split(' ').count();
        expect_frames("start COPY", &wire.read(frames).await?, answer)
    }

    /// The answer to what was sent last. Only the extended protocol needs a
    /// `Sync` for its `ReadyForQuery`.
    async fn answer(self, wire: &mut Wire) -> Result<String> {
        match self {
            Self::Simple => {
                wire.send().await?;
                wire.read_until_ready().await
            }
            Self::Extended => wire.finish().await,
        }
    }

    /// A `COPY` of one row that succeeds.
    async fn copy_row(self, wire: &mut Wire, id: i64) -> Result<()> {
        self.start_copy(wire).await?;
        wire.copy_data(&copy_rows(id, 1)?).copy_done();
        expect_frames("COPY", &self.answer(wire).await?, "C(COPY 1) Z(I)")
    }
}

#[derive(Clone, Copy, Debug)]
enum Interruption {
    Cancel,
    Timeout,
}

/// With one slot left for the user, a `COPY` runs in it and a peer is refused
/// until the `COPY` ends. The other slots are held by portals that were
/// resumed, which must not have given theirs back.
async fn copy_in_the_last_slot(h: &Harness) -> Result<()> {
    let mut victim = Victim::connect(h).await?;
    let block = victim.client.transaction().await?;
    let statement = block
        .prepare("SELECT v FROM generate_series(1, 30) AS t(v)")
        .await?;
    let mut portals = Vec::new();
    for _ in 1..MAX_QUERIES {
        let portal = block.bind(&statement, &[]).await?;
        for page in 0..2 {
            let rows = block.query_portal(&portal, 10).await?;
            ensure!(rows.len() == 10, "page {page}: {} rows", rows.len());
        }
        portals.push(portal);
    }
    let parked = portals.len() as f64;
    ensure!(active_queries(h).await? == parked, "one slot per portal");

    for (id, protocol) in (0..).zip(Protocol::BOTH) {
        let mut wire = Wire::connect(h).await?;
        protocol
            .start_copy(&mut wire)
            .await
            .with_context(|| format!("{protocol:?} COPY in the last slot"))?;
        let error = h
            .lake
            .batch_execute("SELECT 1")
            .await
            .err()
            .with_context(|| format!("{protocol:?}: the open COPY holds no slot"))?;
        ensure_sqlstate(&error, "53400", "peer of an open COPY")?;
        wire.copy_data(&copy_rows(id, 1)?).copy_done();
        expect_frames("COPY", &protocol.answer(&mut wire).await?, "C(COPY 1) Z(I)")?;
        h.lake
            .batch_execute("SELECT 1")
            .await
            .with_context(|| format!("{protocol:?}: the COPY returns its slot"))?;
    }

    let rest = block.query_portal(&portals[0], 0).await?;
    ensure!(rest.len() == 10, "the last page: {} rows", rest.len());
    let active = active_queries(h).await?;
    ensure!(active == parked - 1.0, "a drained portal is over: {active}");
    drop(portals);
    block.rollback().await?;
    ensure_ids(h, &[0, 1]).await?;
    ensure_released(h, "last slot").await
}

/// An interrupted `COPY` fails at the next frame. What the client had already
/// sent after that frame is skipped, and the connection copies again.
async fn fail_and_recover(
    h: &Harness,
    interruption: Interruption,
    published: &mut Vec<i64>,
) -> Result<()> {
    let mut copies = Vec::new();
    for protocol in Protocol::BOTH {
        let mut wire = Wire::connect(h).await?;
        let mut rows = 1;
        match interruption {
            // More than one batch, so the write is already running.
            Interruption::Cancel => rows = 12_000,
            Interruption::Timeout => {
                set_timeout(&mut wire, COPY_TIMEOUT.as_millis()).await?
            }
        }
        protocol.start_copy(&mut wire).await?;
        wire.copy_data(&copy_rows(UNPUBLISHED, rows)?)
            .send()
            .await?;
        copies.push((protocol, wire));
    }
    match interruption {
        Interruption::Cancel => {
            for (_, wire) in &copies {
                pipeline_wire::cancel(h, &wire.cancel_key()).await?;
            }
        }
        Interruption::Timeout => tokio::time::sleep(COPY_TIMEOUT).await,
    }
    for (protocol, mut wire) in copies {
        let case = format!("{protocol:?} COPY, {interruption:?}");
        let row = copy_rows(UNPUBLISHED, 1)?;
        // Alone, so that nothing but this frame can be what fails.
        wire.copy_data(&row).send().await?;
        expect_frames(&case, &wire.read(1).await?, "E(57014)")?;
        wire.copy_data(&row).copy_done();
        expect_frames(&case, &protocol.answer(&mut wire).await?, "Z(I)")?;
        set_timeout(&mut wire, 0).await.context(case)?;
        let id = published.len() as i64;
        protocol.copy_row(&mut wire, id).await?;
        published.push(id);
    }
    ensure_ids(h, published).await?;
    ensure_released(h, &format!("COPY, {interruption:?}")).await
}

/// The client goes away between its cancel request and the next frame.
async fn vanish_after_cancel(h: &Harness, protocol: Protocol) -> Result<()> {
    let committed = table_files(h)?;
    let mut wire = Wire::connect(h).await?;
    protocol.start_copy(&mut wire).await?;
    wire.copy_data(&copy_rows(UNPUBLISHED, 12_000)?)
        .send()
        .await?;
    wait_for_new_file(h, &committed).await?;
    pipeline_wire::cancel(h, &wire.cancel_key()).await?;
    drop(wire);
    let case = format!("{protocol:?} COPY, cancel and disconnect");
    wait_for_files(h, &committed, &case).await?;
    ensure_released(h, &case).await
}

async fn set_timeout(wire: &mut Wire, milliseconds: u128) -> Result<()> {
    wire.query(&format!("SET statement_timeout = {milliseconds}"))
        .send()
        .await?;
    expect_frames("SET", &wire.read_until_ready().await?, "C(SET) Z(I)")
}

fn expect_frames(case: &str, actual: &str, expected: &str) -> Result<()> {
    ensure!(actual == expected, "{case}: {actual:?}, not {expected:?}");
    Ok(())
}

/// Rows in the `COPY` text format, with ids from `first` on.
fn copy_rows(first: i64, count: i64) -> Result<String> {
    let mut rows = String::new();
    for id in first..first + count {
        writeln!(rows, "{id}\tcopied")?;
    }
    Ok(rows)
}

/// A client whose socket the test can close without a protocol goodbye.
struct Victim {
    client: Client,
    connection: JoinHandle<()>,
}

impl Victim {
    async fn connect(h: &Harness) -> Result<Self> {
        let (client, connection) = connect(h).await?;
        Ok(Self { client, connection })
    }

    /// Cancels the running statement. The server closes the socket of a cancel
    /// request once it has acted on it, so what the client sends next comes
    /// after.
    async fn cancel(&self, h: &Harness) -> Result<()> {
        let mut socket = TcpStream::connect(h.lake_addr).await?;
        self.client
            .cancel_token()
            .cancel_query_raw(&mut socket, NoTls)
            .await?;
        tokio::time::timeout(RELEASE_LIMIT, socket.read_to_end(&mut Vec::new()))
            .await
            .context("the server did not close the cancel request")??;
        Ok(())
    }

    /// Opens a block that has already staged one row.
    async fn begin_with_staged_row(&self) -> Result<()> {
        self.client.batch_execute("BEGIN").await?;
        self.client
            .batch_execute(&format!("INSERT INTO {TABLE} VALUES ({UNPUBLISHED}, 'x')"))
            .await
            .context("stage a row")
    }
}

/// Closes the socket as a killed client does. Dropping the driver's own
/// handles instead would send `CopyFail`, `Close` or `Terminate` first.
async fn vanish(connection: JoinHandle<()>) {
    connection.abort();
    let _ = connection.await;
}

async fn connect(h: &Harness) -> Result<(Client, JoinHandle<()>), tokio_postgres::Error> {
    let config = h.lake_config_as(&h.lake_namespace, support::LAKE_USER, None);
    let (client, connection) = config.connect(NoTls).await?;
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok((client, task))
}

/// `COPY` is interrupted after its write has opened a file: by a vanished
/// client, by one that vanishes inside a block, and by a cancel request.
async fn interrupt_copy(h: &Harness, cycle: i64) -> Result<()> {
    h.lake
        .execute(
            &format!("INSERT INTO {TABLE} VALUES ($1, 'kept')"),
            &[&cycle],
        )
        .await
        .context("commit the row that must survive")?;
    let committed = table_files(h)?;

    for in_block in [false, true] {
        let victim = Victim::connect(h).await?;
        if in_block {
            victim.begin_with_staged_row().await?;
        }
        let before_copy = table_files(h)?;
        let sink = start_copy(h, &victim.client, &before_copy).await?;
        vanish(victim.connection).await;
        drop(sink);
        let case = format!("COPY disconnect, in_block={in_block}");
        wait_for_files(h, &committed, &case).await?;
        ensure_released(h, &case).await?;
    }

    let victim = Victim::connect(h).await?;
    let mut sink = start_copy(h, &victim.client, &committed).await?;
    victim.cancel(h).await?;
    let error = sink
        .as_mut()
        .finish()
        .await
        .expect_err("a cancelled COPY must not succeed");
    ensure_sqlstate(&error, "57014", "COPY cancel")?;
    wait_for_files(h, &committed, "COPY cancel").await?;
    victim
        .client
        .batch_execute("SELECT 1")
        .await
        .context("the connection outlives its cancelled COPY")?;
    ensure_released(h, "COPY cancel").await
}

/// Starts a `COPY` and sends rows until its write has opened a file.
async fn start_copy(
    h: &Harness,
    client: &Client,
    before: &Files,
) -> Result<Pin<Box<CopyInSink<Bytes>>>> {
    let copy = client
        .copy_in(&format!("COPY {TABLE} FROM STDIN"))
        .await
        .context("start COPY")?;
    let mut sink = Box::pin(copy);
    // The write starts with the first full batch of 8192 rows.
    let rows = copy_rows(UNPUBLISHED, 12_000)?;
    sink.send(Bytes::from(rows)).await.context("send rows")?;
    wait_for_new_file(h, before).await?;
    Ok(sink)
}

async fn wait_for_new_file(h: &Harness, before: &Files) -> Result<()> {
    eventually("the COPY to open a file", async || {
        Ok(table_files(h)?.len() > before.len())
    })
    .await
}

/// A result is paged, then abandoned: closed early, or left behind by a
/// vanished client.
async fn interrupt_paging(h: &Harness) -> Result<()> {
    for close in [true, false] {
        portal_paging(h, close).await?;
        cursor_paging(h, close).await?;
    }
    Ok(())
}

async fn portal_paging(h: &Harness, close: bool) -> Result<()> {
    let mut victim = Victim::connect(h).await?;
    let block = victim.client.transaction().await?;
    block
        .batch_execute(&format!("INSERT INTO {TABLE} VALUES ({UNPUBLISHED}, 'x')"))
        .await?;
    let portal = block.bind(SERIES, &[]).await?;
    for page in 0..2 {
        let rows = block.query_portal(&portal, 10).await?;
        let values: Vec<i64> = rows.iter().map(|row| row.get(0)).collect();
        ensure!(
            values == (page * 10 + 1..=page * 10 + 10).collect::<Vec<_>>(),
            "portal page {page}: {values:?}"
        );
        let active = active_queries(h).await?;
        ensure!(active == 1.0, "slots after page {page}: {active}");
    }
    if close {
        drop(portal);
        eventually("the closed portal to return its slot", async || {
            Ok(active_queries(h).await? == 0.0)
        })
        .await?;
        block.query_one("SELECT 1", &[]).await?;
        block.rollback().await?;
    } else {
        vanish(victim.connection).await;
    }
    ensure_released(h, &format!("portal paging, close={close}")).await
}

async fn cursor_paging(h: &Harness, close: bool) -> Result<()> {
    let victim = Victim::connect(h).await?;
    victim.begin_with_staged_row().await?;
    let client = &victim.client;
    client
        .batch_execute(&format!("DECLARE c CURSOR FOR {SERIES}"))
        .await?;
    for first in ["1", "11"] {
        let rows = simple_rows(client, "FETCH 10 FROM c").await?;
        ensure!(
            rows.len() == 10 && rows[0] == first,
            "cursor page starting at {first}: {rows:?}"
        );
    }
    if close {
        client.batch_execute("CLOSE c").await?;
        client.batch_execute("ROLLBACK").await?;
    } else {
        vanish(victim.connection).await;
    }
    ensure_released(h, &format!("cursor paging, close={close}")).await
}

/// A client stops reading a result the sockets cannot hold, then cancels it or
/// vanishes. The driver reads no further than the rows it is asked for.
async fn interrupt_stalled_reader(h: &Harness) -> Result<()> {
    for cancel in [true, false] {
        let victim = Victim::connect(h).await?;
        let parameters: [&str; 0] = [];
        let mut rows = pin!(victim.client.query_raw(LARGE_RESULT, parameters).await?);
        rows.next().await.context("the first row")??;
        ensure!(
            active_queries(h).await? == 1.0,
            "the unread result keeps its statement running"
        );
        if cancel {
            victim.cancel(h).await?;
        } else {
            vanish(victim.connection).await;
        }
        ensure_released(h, &format!("stalled reader, cancel={cancel}")).await?;
    }
    Ok(())
}

/// Only the rows committed before each interruption exist.
async fn ensure_committed_rows(h: &Harness, cycle: i64) -> Result<()> {
    ensure_ids(h, &(0..=cycle).collect::<Vec<_>>())
        .await
        .with_context(|| format!("after cycle {cycle}"))
}

async fn ensure_ids(h: &Harness, expected: &[i64]) -> Result<()> {
    let ids: Vec<i64> = h
        .lake
        .query(&format!("SELECT id FROM {TABLE} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    ensure!(ids == expected, "committed rows: {ids:?}, not {expected:?}");
    Ok(())
}

/// Peers can take every connection the server allows and run a statement on
/// each. The refusal of one more proves that the limit was really reached.
async fn every_connection_slot_is_free(h: &Harness) -> Result<()> {
    // `h.lake` holds the first one.
    let mut peers = Vec::new();
    eventually("every connection slot", async || {
        while peers.len() < MAX_CONNECTIONS - 1 {
            match connect(h).await {
                Ok(peer) => peers.push(peer),
                // An interrupted connection may still be closing.
                Err(error) => {
                    ensure_sqlstate(&error, "53300", "peer connection")?;
                    return Ok(false);
                }
            }
        }
        Ok(true)
    })
    .await?;
    for (peer, _) in &peers {
        peer.batch_execute("SELECT 1").await?;
    }
    let error = connect(h).await.err().context("one connection too many")?;
    ensure_sqlstate(&error, "53300", "one connection too many")
}

/// The interrupted client left no statement slot, open block or staged file.
async fn ensure_released(h: &Harness, case: &str) -> Result<()> {
    for gauge in [
        "lakesoul_active_queries",
        "lakesoul_open_transactions",
        "lakesoul_staged_files",
    ] {
        eventually(&format!("{case}: {gauge} to return to 0"), async || {
            Ok(read_gauge(h, gauge).await? == 0.0)
        })
        .await?;
    }
    h.lake
        .batch_execute("SELECT 1")
        .await
        .with_context(|| format!("{case}: a peer statement"))
}

/// The table's files by name, including those a write has not published. Their
/// bytes are not read: an unpublished file may go away during the scan.
fn table_files(h: &Harness) -> Result<Files> {
    let mut files = Files::new();
    let mut directories = vec![h.warehouse_dir.join(&h.lake_namespace).join(TABLE)];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(&directory)
            .with_context(|| format!("list {}", directory.display()))?
        {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                directories.push(entry.path());
            } else {
                files.insert(entry.path());
            }
        }
    }
    Ok(files)
}

async fn wait_for_files(h: &Harness, expected: &Files, case: &str) -> Result<()> {
    eventually(&format!("{case}: unpublished files to go"), async || {
        Ok(table_files(h)? == *expected)
    })
    .await
}

async fn active_queries(h: &Harness) -> Result<f64> {
    read_gauge(h, "lakesoul_active_queries").await
}

async fn read_gauge(h: &Harness, name: &str) -> Result<f64> {
    scrape_metric(h.metrics_addr, name, &[])
        .await?
        .with_context(|| format!("{name} is not exported"))
}

async fn simple_rows(client: &Client, sql: &str) -> Result<Vec<String>> {
    Ok(client
        .simple_query(sql)
        .await?
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .collect())
}

/// Polls `condition` until it holds, for at most [`RELEASE_LIMIT`].
async fn eventually(
    what: &str,
    mut condition: impl AsyncFnMut() -> Result<bool>,
) -> Result<()> {
    tokio::time::timeout(RELEASE_LIMIT, async {
        while !condition().await? {
            tokio::time::sleep(POLL).await;
        }
        Ok(())
    })
    .await
    .with_context(|| format!("timed out waiting for {what}"))?
}
