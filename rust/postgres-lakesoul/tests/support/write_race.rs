// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Two writers race on one table.
//!
//! Writer A runs on the harness coordinator and is held by a [`WriterGate`]
//! at its first `partition_info` insert: its snapshot is taken and its files
//! are written, but it has published nothing. Writer B then runs to
//! completion, and A is released. Every case runs twice: once with B on an
//! independent peer coordinator (its own metadata client), and once with B on
//! another connection of A's coordinator. A case lists the outcomes it allows
//! and the rows they must leave, and each writer's files and commits must
//! match its outcome ([`Harness::reconcile`]).
//!
//! A is held at one of two points ([`Hold`]), and the point decides which
//! branch of the publication a loss takes. At its first `partition_info`
//! insert, A has already read the partition head, so a loss there is the
//! next-version unique-key branch. At the metadata statement that reads the
//! head, A holds only the table identity lock, so a loss there is the
//! "version already moved" branch; A then runs on a coordinator whose
//! metadata connections pass through a [`MetadataProxy`]. The wire contract
//! of both is SQLSTATE `40001`, which is what the cases check; the message
//! is only logged.
//!
//! On one coordinator, two merge commits to the same partition do not race:
//! `commit_data_inner` holds an in-process lock per partition while it
//! publishes. A case whose writers both merge declares it. That lock has no
//! outside signal, so the runner waits for B's files to appear while A is held
//! (B has then reached its publication, whose first step is that lock), lets
//! a short window pass in which an unserialized B would publish and fail the
//! case, releases A, and requires B's commit to be published after A's.

use std::fmt;

use anyhow::{Context, Result, anyhow, ensure};
use tokio_postgres::Client;

use crate::metadata_faults::{MetadataProxy, ProxiedPeer, StatementHold, WriterGate};
use crate::support::{Harness, Outcome, Writer};

/// After B's files exist, how long an unserialized B gets to publish while A
/// is held, when the case says B waits for A. Publishing fails the case; the
/// order of the two publications is checked afterwards either way.
const WAIT_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

/// Upper bound for B to write its files while A is held. Reaching it fails
/// the case; it is never the evidence that B waits.
const FILES_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub type Rows = Vec<Vec<Option<i64>>>;

/// The metadata statement that reads a partition head before an insert-only
/// or strict-CAS publication (`commit_append_files`).
pub const READ_PARTITION_HEAD: &str = "select version, snapshot from partition_info";

/// Where A waits while B runs.
#[derive(Clone, Copy, Debug)]
pub enum Hold {
    /// At A's first `partition_info` insert ([`WriterGate::hold`]).
    PartitionInsert,
    /// At A's metadata `Parse` of a statement containing this text.
    Statement(&'static str),
}

/// A held writer, by either mechanism.
enum Held<'h> {
    Gate(Box<WriterGate<'h>>),
    Statement(StatementHold<'h>),
}

impl Held<'_> {
    async fn held(&self) -> Result<()> {
        match self {
            Self::Gate(gate) => gate.held().await,
            Self::Statement(hold) => hold.held().await,
        }
    }

    async fn release(&mut self) -> Result<()> {
        match self {
            Self::Gate(gate) => gate.release().await,
            Self::Statement(hold) => {
                hold.release();
                Ok(())
            }
        }
    }

    async fn remove(self) -> Result<()> {
        match self {
            Self::Gate(gate) => (*gate).remove().await,
            Self::Statement(hold) => {
                drop(hold);
                Ok(())
            }
        }
    }
}

/// Where the second party of a race runs, relative to the first one.
#[derive(Clone, Copy, Debug)]
pub enum Peer {
    /// An independent coordinator with its own metadata client.
    Coordinator,
    /// Another connection of the first party's coordinator.
    Connection,
}

impl Peer {
    pub const ALL: [Self; 2] = [Self::Coordinator, Self::Connection];

    /// Appended to a table name, so each run has a table of its own.
    pub fn suffix(self) -> &'static str {
        match self {
            Self::Coordinator => "peer",
            Self::Connection => "local",
        }
    }
}

/// A statement's error as its client saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// The SQLSTATE, or `None` for an error without one (a lost connection).
    pub code: Option<String>,
    pub message: String,
}

impl From<&tokio_postgres::Error> for Failure {
    fn from(error: &tokio_postgres::Error) -> Self {
        match error.as_db_error() {
            Some(db) => Self {
                code: Some(db.code().code().to_owned()),
                message: db.message().to_owned(),
            },
            None => Self {
                code: None,
                message: error.to_string(),
            },
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {}",
            self.code.as_deref().unwrap_or("client"),
            self.message
        )
    }
}

/// A statement's row count, or how it failed.
pub type Status = Result<u64, Failure>;

/// `result` with its error kept as a [`Failure`].
pub fn status(result: &Result<u64, tokio_postgres::Error>) -> Status {
    result.as_ref().map(|n| *n).map_err(Failure::from)
}

#[derive(Debug)]
pub struct Observed {
    pub a: Status,
    pub b: Status,
    /// A run again without the gate, when the case retries a `40001`.
    pub retry: Option<Status>,
    /// B waited for A instead of committing while A was held.
    pub b_waited: bool,
    /// For a case that serializes locally: whether B's commit was published
    /// after A's.
    pub order: Option<Result<(), String>>,
    pub rows: Rows,
    /// `(partition, version, commit_op)` of the target, by its table id.
    pub versions: Vec<(String, i32, Option<String>)>,
    /// Whether each writer's files and commits match its outcome.
    pub files: Result<(), String>,
}

pub struct Case {
    pub name: &'static str,
    /// The table's name; each run appends its peer's suffix, and `{t}` in the
    /// statements below stands for the result.
    pub table: &'static str,
    /// Columns and options after `CREATE TABLE {t}`.
    pub ddl: &'static str,
    pub seed: Option<&'static str>,
    pub a: &'static str,
    pub b: &'static str,
    pub read: &'static str,
    pub hold: Hold,
    /// Run A once more after a `40001`, as a client retrying it would.
    pub retry: bool,
    /// Both writers publish merge commits, so on one coordinator B waits for
    /// A's in-process partition lock.
    pub serializes_locally: bool,
    pub allowed: fn(&Observed) -> bool,
    pub expectation: &'static str,
}

pub fn ok(n: u64) -> Status {
    Ok(n)
}

/// Whether a statement matched and changed rows. The exact count is checked
/// separately: every statement here matches one row, so PostgreSQL reports 1.
pub fn applied(result: &Status) -> bool {
    matches!(result, Ok(n) if *n > 0)
}

/// Whether a statement failed with SQLSTATE `code`.
pub fn failed(result: &Status, code: &str) -> bool {
    matches!(result, Err(failure) if failure.code.as_deref() == Some(code))
}

/// Whether the retry ran and returned `expected`, or failed with `code`.
pub fn retried(observed: &Observed, expected: Result<u64, &str>) -> bool {
    match (&observed.retry, expected) {
        (Some(result), Ok(n)) => *result == Ok(n),
        (Some(result), Err(code)) => failed(result, code),
        (None, _) => false,
    }
}

pub fn row(values: &[i64]) -> Vec<Option<i64>> {
    values.iter().copied().map(Some).collect()
}

/// Run every case with B on each kind of peer.
pub async fn run_cases(h: &Harness, cases: &[Case]) -> Result<()> {
    let isolation: String = h
        .reference
        .query_one(
            "SELECT current_setting('default_transaction_isolation')",
            &[],
        )
        .await?
        .get(0);
    eprintln!("write-race metadata default_transaction_isolation={isolation}");
    for case in cases {
        for peer in Peer::ALL {
            let table = format!("{}_{}", case.table, peer.suffix());
            h.lake
                .batch_execute(&format!("CREATE TABLE {table} {}", case.ddl))
                .await
                .with_context(|| format!("create {table}"))?;
            if let Some(seed) = case.seed {
                h.lake
                    .batch_execute(&seed.replace("{t}", &table))
                    .await
                    .with_context(|| format!("seed {table}"))?;
            }
        }
    }
    // Peer coordinators load their catalog at startup, after every table
    // exists.
    let coordinator = h.connect_peer_coordinator().await?;
    let connection = h.connect_lake().await?;
    let proxied = if cases
        .iter()
        .any(|case| matches!(case.hold, Hold::Statement(_)))
    {
        Some(ProxiedPeer::start(h).await?)
    } else {
        None
    };
    let mut defects = Vec::new();
    for case in cases {
        for peer in Peer::ALL {
            let table = format!("{}_{}", case.table, peer.suffix());
            // A on the harness coordinator, or on the proxied one for a
            // statement hold; B on another coordinator or on A's.
            let (a, b, proxy) = match (case.hold, peer, &proxied) {
                (Hold::PartitionInsert, Peer::Coordinator, _) => {
                    (&h.lake, &coordinator, None)
                }
                (Hold::PartitionInsert, Peer::Connection, _) => {
                    (&h.lake, &connection, None)
                }
                (Hold::Statement(_), Peer::Coordinator, Some(proxied)) => {
                    (&proxied.writer, &h.lake, Some(&proxied.proxy))
                }
                (Hold::Statement(_), Peer::Connection, Some(proxied)) => {
                    (&proxied.writer, &proxied.other, Some(&proxied.proxy))
                }
                (Hold::Statement(_), _, None) => {
                    unreachable!("started for statement holds")
                }
            };
            let observed = race(h, a, b, proxy, peer, case, &table)
                .await
                .with_context(|| format!("case={} peer={peer:?}", case.name))?;
            let mut problems = Vec::new();
            if !(case.allowed)(&observed) {
                problems.push("state".to_string());
            }
            if let Err(files) = &observed.files {
                problems.push(format!("files({files})"));
            }
            if let Some(Err(order)) = &observed.order {
                problems.push(format!("order({order})"));
            }
            for (writer, result) in [
                ("A", Some(&observed.a)),
                ("B", Some(&observed.b)),
                ("retry", observed.retry.as_ref()),
            ] {
                if let Some(Ok(n)) = result
                    && *n > 1
                {
                    problems.push(format!("count({writer} reported {n}, PostgreSQL 1)"));
                }
            }
            let pass = problems.is_empty();
            eprintln!(
                "{} case={} peer={peer:?} a=[{}] b=[{}]\n  A: {:?}\n  B: {:?}{}\n  retry: {:?}\n  rows: {:?}\n  versions: {:?}\n  allowed: {}",
                if pass {
                    "PASS".to_string()
                } else {
                    format!("DEFECT {problems:?}")
                },
                case.name,
                case.a,
                case.b,
                observed.a,
                observed.b,
                if observed.b_waited {
                    " (waited for A)"
                } else {
                    ""
                },
                observed.retry,
                observed.rows,
                observed.versions,
                case.expectation,
            );
            if !pass {
                defects.push(format!(
                    "{} ({peer:?}): {}",
                    case.name,
                    problems.join(", ")
                ));
            }
        }
    }
    ensure!(
        defects.is_empty(),
        "races outside their allowed outcomes: {defects:?}"
    );
    Ok(())
}

async fn race(
    h: &Harness,
    writer: &Client,
    client: &Client,
    proxy: Option<&MetadataProxy>,
    peer: Peer,
    case: &Case,
    table: &str,
) -> Result<Observed> {
    let sql = |statement: &str| statement.replace("{t}", table);
    let (a_sql, b_sql) = (sql(case.a), sql(case.b));
    let waits = case.serializes_locally && matches!(peer, Peer::Connection);
    let identity = h.table_identity(table).await?;
    let baseline = h.table_baseline(&identity).await?;
    let mut gate = match case.hold {
        Hold::PartitionInsert => {
            Held::Gate(Box::new(WriterGate::hold(h, &identity.table_id).await?))
        }
        Hold::Statement(text) => Held::Statement(
            proxy
                .context("a statement hold needs the proxied coordinator")?
                .hold_statement(text)
                .await,
        ),
    };

    let a = writer.execute(&a_sql, &[]);
    tokio::pin!(a);
    let b = client.execute(&b_sql, &[]);
    tokio::pin!(b);
    let concurrent = async {
        gate.held().await.context("A never reached its hold")?;
        // A is held with its files written: everything new so far is A's.
        let a_files = h.files_since(&baseline).await?;
        ensure!(!a_files.is_empty(), "A was held before it wrote a file");
        if waits {
            // B's files appearing is the signal that B reached its
            // publication, whose first step takes the lock A holds.
            let deadline = tokio::time::Instant::now() + FILES_TIMEOUT;
            while h.new_files(&baseline, &a_files).await?.is_empty() {
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "B never wrote its files while A was held"
                );
                tokio::select! {
                    result = &mut b => anyhow::bail!(
                        "B finished before it wrote a file: {result:?}"
                    ),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
                }
            }
            if let Ok(result) = tokio::time::timeout(WAIT_WINDOW, &mut b).await {
                anyhow::bail!(
                    "B finished while A was held ({result:?}), but two merge commits \
                     on one coordinator should serialize"
                );
            }
            return Ok::<_, anyhow::Error>((None, a_files));
        }
        let b = match tokio::time::timeout(std::time::Duration::from_secs(15), &mut b)
            .await
        {
            Ok(result) => result,
            Err(_) => {
                let chain = h
                    .reference
                    .query(
                        "SELECT pid, pg_blocking_pids(pid)::text, wait_event_type, \
                         wait_event, state, left(query, 300) FROM pg_stat_activity \
                         WHERE datname = current_database() AND pid <> pg_backend_pid() \
                         AND (wait_event_type = 'Lock' OR state <> 'idle')",
                        &[],
                    )
                    .await?
                    .iter()
                    .map(|r| {
                        format!(
                            "pid={} blocked_by={} wait={:?}/{:?} state={:?} query={:?}",
                            r.get::<_, i32>(0),
                            r.get::<_, String>(1),
                            r.get::<_, Option<String>>(2),
                            r.get::<_, Option<String>>(3),
                            r.get::<_, Option<String>>(4),
                            r.get::<_, Option<String>>(5),
                        )
                    })
                    .collect::<Vec<_>>();
                anyhow::bail!("B did not finish while A was held:\n{}", chain.join("\n"));
            }
        };
        Ok((Some(b), a_files))
    };
    let held = tokio::select! {
        held = concurrent => held,
        a = &mut a => Err(anyhow!("A finished before the gate: {a:?}")),
    };
    let released = gate.release().await;
    let a = if held.is_ok() && released.is_ok() {
        Some(a.await)
    } else {
        None
    };
    gate.remove().await?;
    released?;
    let (finished, a_files) = held?;
    let b_waited = finished.is_none();
    let b = match finished {
        Some(result) => result,
        None => b.await,
    };
    let b_files = h.new_files(&baseline, &a_files).await?;
    let a = a.expect("A awaited after B");
    ensure!(
        b.is_err() || !b_files.is_empty(),
        "B committed without writing a file"
    );

    let mut writers = vec![
        Writer::new("A", Outcome::of_rows(&a), a_files.clone()),
        Writer::new("B", Outcome::of_rows(&b), b_files.clone()),
    ];
    // A serialized B publishes after A.
    let order = if waits {
        Some(match (a_files.first(), b_files.first()) {
            (Some(a_file), Some(b_file)) => {
                let a_version = h.publication_version(&baseline, a_file).await?;
                let b_version = h.publication_version(&baseline, b_file).await?;
                match (a_version, b_version) {
                    (Some(a_version), Some(b_version)) if a_version < b_version => Ok(()),
                    versions => Err(format!(
                        "B's commit must be published after A's, got versions {versions:?}"
                    )),
                }
            }
            _ => Err("both writers must have written files".to_owned()),
        })
    } else {
        None
    };
    let retry_conflict = a
        .as_ref()
        .err()
        .and_then(|error| error.code())
        .is_some_and(|code| code.code() == "40001");
    let retry = if case.retry && retry_conflict {
        let result = writer.execute(&a_sql, &[]).await;
        let written = h
            .files_since(&baseline)
            .await?
            .into_iter()
            .filter(|path| !a_files.contains(path) && !b_files.contains(path))
            .collect();
        writers.push(Writer::new("A retry", Outcome::of_rows(&result), written));
        Some(status(&result))
    } else {
        None
    };
    let files = h
        .reconcile(&baseline, &writers)
        .await
        .map_err(|error| format!("{error:#}"));
    let rows = h
        .lake
        .query(&sql(case.read), &[])
        .await
        .with_context(|| format!("read {table}"))?
        .iter()
        .map(|r| (0..r.len()).map(|i| r.get::<_, Option<i64>>(i)).collect())
        .collect();
    let versions = h
        .reference
        .query(
            "SELECT partition_desc, version, commit_op FROM public.partition_info \
             WHERE table_id = $1 ORDER BY partition_desc, version",
            &[&identity.table_id],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    Ok(Observed {
        a: status(&a),
        b: status(&b),
        retry,
        b_waited,
        order,
        rows,
        versions,
        files,
    })
}
