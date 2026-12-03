// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Same-key races between two writers on one partition.
//!
//! Writer A runs on the harness coordinator and is held before its first
//! `partition_info` insert: its snapshot is captured and its files are
//! written, but it has not claimed a partition version. Writer B then runs a
//! statement on the same key through an independent peer coordinator and
//! commits. A is released afterwards. Each case lists the outcomes PostgreSQL
//! READ COMMITTED allows (A re-reads the row, or A fails with `40001`); a
//! result that equals no serial order of the two statements, or a count that
//! differs from PostgreSQL's, fails the case.
//!
//! CDC `UPDATE`/`DELETE` once published rebaseable merge commits, which let
//! A's rows computed from a stale snapshot land on top of B's: a lost
//! increment, a lost column, a deleted key made visible again, and a delete
//! of a row that no longer matched. They now publish with strict CAS like the
//! plain-table `UPDATE`. The sparse upsert does not read the old row, so it
//! still rebases, and both of its writes must land. It once rebased even when
//! its file also carried an INSERT-listed column it did not assign: on a
//! matched key that column held the snapshot's old value, and on a key the
//! peer had just inserted it held the INSERT value, so the rebased file
//! reverted the peer's change. Such an upsert now keeps strict CAS, as does
//! a sparse upsert with `RETURNING`, whose unwritten columns come from the
//! snapshot.

use anyhow::{Context, Result, anyhow, ensure};
use tokio_postgres::Client;

use crate::pg_commit_proxy::PARTITION_INFO_FAULTS;
use crate::support::{self, Harness};

type Rows = Vec<Vec<Option<i64>>>;

#[derive(Debug)]
struct Observed {
    a: Result<u64, String>,
    b: Result<u64, String>,
    rows: Rows,
    /// `(partition, version, commit_op)` of the target, by its table id.
    versions: Vec<(String, i32, Option<String>)>,
}

struct Case {
    name: &'static str,
    table: &'static str,
    ddl: &'static str,
    seed: &'static str,
    a: &'static str,
    b: &'static str,
    read: &'static str,
    allowed: fn(&Observed) -> bool,
    expectation: &'static str,
}

fn ok(n: u64) -> Result<u64, String> {
    Ok(n)
}

/// Whether a statement matched and changed rows. The exact count is checked
/// separately: every statement here matches one row, so PostgreSQL reports 1.
fn applied(result: &Result<u64, String>) -> bool {
    matches!(result, Ok(n) if *n > 0)
}

/// Whether a statement failed with `code` (the message is kept for the log).
fn failed(result: &Result<u64, String>, code: &str) -> bool {
    matches!(result, Err(e) if e.split(':').next() == Some(code))
}

fn row(values: &[i64]) -> Vec<Option<i64>> {
    values.iter().copied().map(Some).collect()
}

const CDC_VAL: &str = "(id BIGINT PRIMARY KEY, op TEXT, val BIGINT) \
     WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')";

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "control-plain-increment",
            table: "race_plain_inc",
            ddl: "(id BIGINT PRIMARY KEY, val BIGINT)",
            seed: "INSERT INTO race_plain_inc VALUES (1, 0)",
            a: "UPDATE race_plain_inc SET val = val + 1 WHERE id = 1",
            b: "UPDATE race_plain_inc SET val = val + 1 WHERE id = 1",
            read: "SELECT id, val FROM race_plain_inc ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && ((failed(&o.a, "40001") && o.rows == [row(&[1, 1])])
                        || (applied(&o.a) && o.rows == [row(&[1, 2])]))
            },
            expectation: "A 40001 with val=1, or both UPDATE 1 with val=2",
        },
        Case {
            name: "control-sparse-upsert-disjoint",
            table: "race_sparse",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO race_sparse VALUES (1, 0, 0)",
            a: "INSERT INTO race_sparse (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO race_sparse (id, b) VALUES (1, 2) \
                ON CONFLICT (id) DO UPDATE SET b = EXCLUDED.b",
            read: "SELECT id, a, b FROM race_sparse ORDER BY id",
            // The sparse upsert reads no old value, so it rebases: both
            // writes land, and `40001` would mean it no longer does.
            allowed: |o| applied(&o.b) && applied(&o.a) && o.rows == [row(&[1, 1, 2])],
            expectation: "both INSERT 0 1 with (1,2)",
        },
        Case {
            name: "control-sparse-upsert-fresh-key",
            table: "race_sparse_fresh",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO race_sparse_fresh VALUES (2, 0, 0)",
            a: "INSERT INTO race_sparse_fresh (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO race_sparse_fresh VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM race_sparse_fresh ORDER BY id",
            // A's snapshot has no key 1, but its file holds only the key and
            // `a`, so rebased over B's row it updates `a` as PostgreSQL's
            // conflict branch would and keeps B's `b`.
            allowed: |o| {
                applied(&o.b)
                    && applied(&o.a)
                    && o.rows == [row(&[1, 1, 7]), row(&[2, 0, 0])]
            },
            expectation: "both INSERT 0 1 with (1,1,7)",
        },
        Case {
            name: "sparse-upsert-returning-fresh-key",
            table: "race_sparse_returning",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO race_sparse_returning VALUES (2, 0, 0)",
            a: "INSERT INTO race_sparse_returning (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a RETURNING id, a, b",
            b: "INSERT INTO race_sparse_returning VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM race_sparse_returning ORDER BY id",
            // RETURNING was computed from A's snapshot (b NULL for a fresh
            // key); rebased over B's row it would report (1, 1, NULL) while
            // the table holds (1, 1, 7), which no serial order returns. The
            // count alone cannot show the returned row, so require strict CAS.
            allowed: |o| {
                applied(&o.b)
                    && failed(&o.a, "40001")
                    && o.rows == [row(&[1, 5, 7]), row(&[2, 0, 0])]
            },
            expectation: "A 40001 with (5,7): RETURNING keeps strict CAS",
        },
        Case {
            name: "sparse-upsert-listed-unassigned-column",
            table: "race_sparse_listed",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO race_sparse_listed VALUES (1, 0, 0)",
            a: "INSERT INTO race_sparse_listed (id, a, b) VALUES (1, 1, 9) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "UPDATE race_sparse_listed SET b = 2 WHERE id = 1",
            read: "SELECT id, a, b FROM race_sparse_listed ORDER BY id",
            allowed: |o| {
                applied(&o.b) && failed(&o.a, "40001") && o.rows == [row(&[1, 0, 2])]
            },
            expectation: "A 40001; B's (1,0,2) remains",
        },
        Case {
            name: "sparse-upsert-fresh-key-listed-column",
            table: "race_sparse_listed_fresh",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO race_sparse_listed_fresh VALUES (2, 0, 0)",
            a: "INSERT INTO race_sparse_listed_fresh (id, a, b) VALUES (1, 1, 9) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO race_sparse_listed_fresh VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM race_sparse_listed_fresh ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && failed(&o.a, "40001")
                    && o.rows == [row(&[1, 5, 7]), row(&[2, 0, 0])]
            },
            expectation: "A 40001; B's (1,5,7) remains",
        },
        Case {
            name: "cdc-increment",
            table: "race_cdc_inc",
            ddl: CDC_VAL,
            seed: "INSERT INTO race_cdc_inc VALUES (1, 'insert', 0)",
            a: "UPDATE race_cdc_inc SET val = val + 1 WHERE id = 1",
            b: "UPDATE race_cdc_inc SET val = val + 1 WHERE id = 1",
            read: "SELECT id, val FROM race_cdc_inc ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && ((failed(&o.a, "40001") && o.rows == [row(&[1, 1])])
                        || (applied(&o.a) && o.rows == [row(&[1, 2])]))
            },
            expectation: "A 40001 with val=1, or both UPDATE 1 with val=2",
        },
        Case {
            name: "cdc-disjoint-columns",
            table: "race_cdc_cols",
            ddl: "(id BIGINT PRIMARY KEY, op TEXT, a BIGINT, b BIGINT) \
                  WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')",
            seed: "INSERT INTO race_cdc_cols VALUES (1, 'insert', 0, 0)",
            a: "UPDATE race_cdc_cols SET a = 1 WHERE id = 1",
            b: "UPDATE race_cdc_cols SET b = 2 WHERE id = 1",
            read: "SELECT id, a, b FROM race_cdc_cols ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && ((failed(&o.a, "40001") && o.rows == [row(&[1, 0, 2])])
                        || (applied(&o.a) && o.rows == [row(&[1, 1, 2])]))
            },
            expectation: "A 40001 with (0,2), or both UPDATE 1 with (1,2)",
        },
        Case {
            name: "cdc-update-after-delete",
            table: "race_cdc_resurrect",
            ddl: CDC_VAL,
            seed: "INSERT INTO race_cdc_resurrect VALUES (1, 'insert', 0)",
            a: "UPDATE race_cdc_resurrect SET val = 5 WHERE id = 1",
            b: "DELETE FROM race_cdc_resurrect WHERE id = 1",
            read: "SELECT id, val FROM race_cdc_resurrect ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && (failed(&o.a, "40001") || o.a == ok(0))
                    && o.rows.is_empty()
            },
            expectation: "A 40001 or UPDATE 0; the deleted key stays deleted",
        },
        Case {
            name: "cdc-delete-stale-where",
            table: "race_cdc_stale_del",
            ddl: CDC_VAL,
            seed: "INSERT INTO race_cdc_stale_del VALUES (1, 'insert', 0)",
            a: "DELETE FROM race_cdc_stale_del WHERE val = 0",
            b: "UPDATE race_cdc_stale_del SET val = 1 WHERE id = 1",
            read: "SELECT id, val FROM race_cdc_stale_del ORDER BY id",
            allowed: |o| {
                applied(&o.b)
                    && (failed(&o.a, "40001") || o.a == ok(0))
                    && o.rows == [row(&[1, 1])]
            },
            expectation: "A 40001 or DELETE 0; the updated row (1,1) survives",
        },
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_rebase_same_key_races() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { run(h).await })).await
}

async fn run(h: &Harness) -> Result<()> {
    let cases = cases();
    for case in &cases {
        h.lake
            .batch_execute(&format!("CREATE TABLE {} {}", case.table, case.ddl))
            .await
            .with_context(|| format!("create {}", case.table))?;
        h.lake
            .batch_execute(case.seed)
            .await
            .with_context(|| format!("seed {}", case.table))?;
    }
    // The peer loads its catalog at startup, after every table exists.
    let peer = h.connect_peer_coordinator().await?;
    let mut defects = Vec::new();
    for case in &cases {
        let observed = race(h, &peer, case).await?;
        let mut problems = Vec::new();
        if !(case.allowed)(&observed) {
            problems.push("state".to_string());
        }
        for (writer, result) in [("A", &observed.a), ("B", &observed.b)] {
            if let Ok(n) = result
                && *n > 1
            {
                problems.push(format!("count({writer} reported {n}, PostgreSQL 1)"));
            }
        }
        let pass = problems.is_empty();
        eprintln!(
            "{} case={} a=[{}] b=[{}]\n  A: {:?}\n  B: {:?}\n  rows: {:?}\n  versions: {:?}\n  allowed: {}",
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
            observed.rows,
            observed.versions,
            case.expectation,
        );
        if !pass {
            defects.push(format!("{}: {}", case.name, problems.join(", ")));
        }
    }
    ensure!(
        defects.is_empty(),
        "same-key races equal no serial order: {defects:?}"
    );
    Ok(())
}

async fn race(h: &Harness, peer: &Client, case: &Case) -> Result<Observed> {
    let id: String = h
        .reference
        .query_one(
            "SELECT table_id FROM public.table_info \
             WHERE table_namespace = $1 AND table_name = $2",
            &[&h.lake_namespace, &case.table],
        )
        .await?
        .get(0);
    let faults = PARTITION_INFO_FAULTS.lock().await;
    let gate = h.connect_reference().await?;
    let pid: i32 = gate.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let key = i64::from(pid);
    gate.query_one("SELECT pg_advisory_lock($1)", &[&key])
        .await?;
    let fault = format!("race_gate_{pid}");
    // Only A's first partition version waits (a BEFORE trigger, so no
    // version key is taken yet): B's insert draws a later sequence value and
    // passes, so B publishes while A's rows are fixed but unpublished.
    h.reference
        .batch_execute(&format!(
            "
        CREATE SEQUENCE public.{fault};
        CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.table_id = '{id}' THEN
                IF nextval('public.{fault}') = 1 THEN
                    PERFORM pg_advisory_xact_lock({key}::bigint);
                END IF;
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER {fault} BEFORE INSERT ON public.partition_info
            FOR EACH ROW EXECUTE FUNCTION public.{fault}();"
        ))
        .await?;

    let a = h.lake.execute(case.a, &[]);
    tokio::pin!(a);
    let concurrent = async {
        h.wait_for_metadata_blocker(pid)
            .await
            .context("A never reached its partition publication")?;
        match tokio::time::timeout(
            std::time::Duration::from_secs(15),
            peer.execute(case.b, &[]),
        )
        .await
        {
            Ok(result) => Ok(result),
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
                Err(anyhow!(
                    "B did not finish while A was held (gate pid {pid}):\n{}",
                    chain.join("\n")
                ))
            }
        }
    };
    let b = tokio::select! {
        b = concurrent => b,
        a = &mut a => Err(anyhow!("A finished before the gate: {a:?}")),
    };
    gate.query_one("SELECT pg_advisory_unlock($1)", &[&key])
        .await?;
    let a = if b.is_ok() { Some(a.await) } else { None };
    h.reference
        .batch_execute(&format!(
            "DROP TRIGGER {fault} ON public.partition_info; \
             DROP FUNCTION public.{fault}(); DROP SEQUENCE public.{fault};"
        ))
        .await?;
    drop(faults);
    let b = b?;
    let a = a.expect("A awaited after B");

    let rows = h
        .lake
        .query(case.read, &[])
        .await
        .with_context(|| format!("read {}", case.table))?
        .iter()
        .map(|r| (0..r.len()).map(|i| r.get::<_, Option<i64>>(i)).collect())
        .collect();
    let versions = h
        .reference
        .query(
            "SELECT partition_desc, version, commit_op FROM public.partition_info \
             WHERE table_id = $1 ORDER BY partition_desc, version",
            &[&id],
        )
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    Ok(Observed {
        a: a.map_err(describe),
        b: b.map_err(describe),
        rows,
        versions,
    })
}

fn describe(error: tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => format!("client: {error}"),
    }
}
