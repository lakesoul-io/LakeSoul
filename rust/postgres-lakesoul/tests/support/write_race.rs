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
//! A is held at one of two points ([`Hold`]). At its first `partition_info`
//! insert, it has already read the partition head, so a loss there is the
//! next-version unique-key branch of the publication. At the metadata
//! statement that reads the head, it holds only the table identity lock, so
//! a loss there is the "version already moved" branch; A then runs on a
//! coordinator whose metadata connections pass through a [`MetadataProxy`].
//!
//! On one coordinator, two merge commits to the same partition do not race:
//! `commit_data_inner` holds an in-process lock per partition while it
//! publishes. A case whose writers both merge declares it, and there B must
//! still be waiting while A is held; A is then released, and the outcome is
//! that of A followed by B.

use std::collections::BTreeSet;

use anyhow::{Context, Result, anyhow, ensure};
use lakesoul_metadata::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
use tokio_postgres::{Client, Config};

use crate::pg_commit_proxy::{MetadataProxy, StatementHold, WriterGate};
use crate::support::{Harness, Outcome, Writer};

/// How long B gets to show it does not finish while A is held, when the
/// case says it waits for A. Finishing proves it does not wait; not finishing
/// within this window is taken as waiting, and the outcome must then match
/// A followed by B either way.
const WAIT_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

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
    Gate(WriterGate<'h>),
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
            Self::Gate(gate) => gate.remove().await,
            Self::Statement(hold) => {
                drop(hold);
                Ok(())
            }
        }
    }
}

/// Where writer B runs.
#[derive(Clone, Copy, Debug)]
pub enum Peer {
    /// An independent coordinator with its own metadata client.
    Coordinator,
    /// Another connection of A's coordinator.
    Connection,
}

impl Peer {
    const ALL: [Self; 2] = [Self::Coordinator, Self::Connection];

    fn suffix(self) -> &'static str {
        match self {
            Self::Coordinator => "peer",
            Self::Connection => "local",
        }
    }
}

#[derive(Debug)]
pub struct Observed {
    pub a: Result<u64, String>,
    pub b: Result<u64, String>,
    /// A run again without the gate, when the case retries a `40001`.
    pub retry: Option<Result<u64, String>>,
    /// B waited for A instead of committing while A was held.
    pub b_waited: bool,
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

pub fn ok(n: u64) -> Result<u64, String> {
    Ok(n)
}

/// Whether a statement matched and changed rows. The exact count is checked
/// separately: every statement here matches one row, so PostgreSQL reports 1.
pub fn applied(result: &Result<u64, String>) -> bool {
    matches!(result, Ok(n) if *n > 0)
}

/// Whether a statement failed with `code` (the message is kept for the log).
pub fn failed(result: &Result<u64, String>, code: &str) -> bool {
    matches!(result, Err(e) if e.split(':').next() == Some(code))
}

/// `40001` from the next-version unique-key branch.
pub fn lost_race(result: &Result<u64, String>) -> bool {
    failed(result, "40001")
        && result
            .as_ref()
            .is_err_and(|e| e.contains("lost the partition version race"))
}

/// `40001` because the partition head moved past the writer's snapshot.
pub fn version_moved(result: &Result<u64, String>) -> bool {
    failed(result, "40001")
        && result.as_ref().is_err_and(|e| {
            e.contains("snapshot conflict") && e.contains("expected version")
        })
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
        let config: Config =
            pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
        let proxy = MetadataProxy::start(&config).await?;
        let writer = h
            .connect_peer_with_metadata(Some((proxy.addr, &config)))
            .await?;
        let other = h.connect_last_peer().await?;
        Some((proxy, writer, other))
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
                (Hold::Statement(_), Peer::Coordinator, Some((proxy, writer, _))) => {
                    (writer, &h.lake, Some(proxy))
                }
                (Hold::Statement(_), Peer::Connection, Some((proxy, writer, other))) => {
                    (writer, other, Some(proxy))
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
            Held::Gate(WriterGate::hold(h, &identity.table_id).await?)
        }
        Hold::Statement(text) => Held::Statement(
            proxy
                .context("a statement hold needs the proxied coordinator")?
                .hold_statement(text),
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
    let b_files: BTreeSet<String> = h
        .files_since(&baseline)
        .await?
        .difference(&a_files)
        .cloned()
        .collect();
    let a = a.expect("A awaited after B");
    ensure!(
        b.is_err() || !b_files.is_empty(),
        "B committed without writing a file"
    );

    let mut writers = vec![
        Writer::new("A", Outcome::of(&a), a_files.clone()),
        Writer::new("B", Outcome::of(&b), b_files.clone()),
    ];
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
        writers.push(Writer::new("A retry", Outcome::of(&result), written));
        Some(result.map_err(describe))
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
        a: a.map_err(describe),
        b: b.map_err(describe),
        retry,
        b_waited,
        rows,
        versions,
        files,
    })
}

fn describe(error: tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => format!("client: {error}"),
    }
}
