// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! An autocommit `DROP TABLE` racing an in-flight write, in both lock orders.
//!
//! A publication share-locks the table's `table_info` row by its original id,
//! and a DROP locks it `FOR UPDATE` before it cascades. So whichever takes the
//! row first wins, and the other waits.
//!
//! - **Writer first:** the writer is held at its `partition_info` insert,
//!   holding the share lock. The DROP must wait for it; once released, the
//!   writer commits and the DROP removes its rows too.
//! - **DROP first:** the DROP is held at its first cascade delete, holding the
//!   row lock. The writer must wait for it; once released, the writer finds
//!   its table gone, answers `42P01` and deletes its own files.
//!
//! Either way the DROP succeeds and no metadata row of the old id is left
//! (`assert_dropped`). A DROP keeps the files already written (B4), so a
//! committed writer's files stay on disk. Each case runs with the DROP on an
//! independent peer coordinator and on another connection of the writer's
//! coordinator.

use std::collections::BTreeSet;

use anyhow::{Context, Result, anyhow, ensure};
use tokio_postgres::Client;

use crate::metadata_faults::WriterGate;
use crate::support::{self, Harness, Outcome, Writer};
use crate::write_race::{Failure, Peer};

const KEYED: &str = "(id BIGINT PRIMARY KEY, val BIGINT)";

struct Case {
    name: &'static str,
    ddl: &'static str,
    seed: &'static str,
    /// The write; `{t}` names the table.
    write: &'static str,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "pk-insert",
            ddl: KEYED,
            seed: "INSERT INTO {t} VALUES (0, 0)",
            write: "INSERT INTO {t} VALUES (1, 1)",
        },
        Case {
            name: "update",
            ddl: KEYED,
            seed: "INSERT INTO {t} VALUES (0, 0)",
            write: "UPDATE {t} SET val = 5 WHERE id = 0",
        },
        Case {
            name: "keyed-delete",
            ddl: KEYED,
            seed: "INSERT INTO {t} VALUES (0, 0), (1, 1)",
            write: "DELETE FROM {t} WHERE id = 0",
        },
        Case {
            name: "append",
            ddl: "(id BIGINT, val BIGINT)",
            seed: "INSERT INTO {t} VALUES (0, 0)",
            write: "INSERT INTO {t} VALUES (1, 1)",
        },
        Case {
            name: "sparse-upsert",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: "INSERT INTO {t} VALUES (0, 0, 0)",
            write: "INSERT INTO {t} (id, a) VALUES (0, 1) ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
        },
    ]
}

#[derive(Clone, Copy, Debug)]
enum Order {
    WriterFirst,
    DropFirst,
}

fn table(case: &Case, order: Order, dropper: Peer) -> String {
    let order = match order {
        Order::WriterFirst => "wf",
        Order::DropFirst => "df",
    };
    format!(
        "drop_{}_{order}_{}",
        case.name.replace('-', "_"),
        dropper.suffix()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_races() -> Result<()> {
    support::run_exclusive_suite(|h| Box::pin(run(h))).await
}

async fn run(h: &Harness) -> Result<()> {
    let cases = cases();
    let runs = cases
        .iter()
        .flat_map(|case| {
            [Order::WriterFirst, Order::DropFirst]
                .into_iter()
                .flat_map(move |order| {
                    Peer::ALL
                        .into_iter()
                        .map(move |dropper| (case, order, dropper))
                })
        })
        .collect::<Vec<_>>();
    for (case, order, dropper) in &runs {
        let t = table(case, *order, *dropper);
        h.lake
            .batch_execute(&format!("CREATE TABLE {t} {}", case.ddl))
            .await
            .with_context(|| format!("create {t}"))?;
        h.lake
            .batch_execute(&case.seed.replace("{t}", &t))
            .await
            .with_context(|| format!("seed {t}"))?;
    }
    // The peer loads its catalog at startup, after every table exists.
    let coordinator = h.connect_peer_coordinator().await?;
    let connection = h.connect_lake().await?;
    let mut defects = Vec::new();
    for (case, order, dropper) in runs {
        let t = table(case, order, dropper);
        let client = match dropper {
            Peer::Coordinator => &coordinator,
            Peer::Connection => &connection,
        };
        let problems = race(h, client, case, order, &t).await.with_context(|| {
            format!("case={} order={order:?} dropper={dropper:?}", case.name)
        })?;
        eprintln!(
            "{} case={} order={order:?} dropper={dropper:?}",
            if problems.is_empty() {
                "PASS".to_owned()
            } else {
                format!("DEFECT {problems:?}")
            },
            case.name,
        );
        if !problems.is_empty() {
            defects.push(format!(
                "{} {order:?} {dropper:?}: {}",
                case.name,
                problems.join("; ")
            ));
        }
    }
    ensure!(
        defects.is_empty(),
        "DROP races broke their contract: {defects:?}"
    );
    Ok(())
}

/// Run one race and return what broke its contract.
async fn race(
    h: &Harness,
    client: &Client,
    case: &Case,
    order: Order,
    table: &str,
) -> Result<Vec<String>> {
    let write_sql = case.write.replace("{t}", table);
    let drop_sql = format!("DROP TABLE {table}");
    let identity = h.table_identity(table).await?;
    let baseline = h.table_baseline(&identity).await?;
    let mut gate = match order {
        Order::WriterFirst => WriterGate::hold(h, &identity.table_id).await?,
        Order::DropFirst => WriterGate::hold_drop(h, &identity.table_id).await?,
    };
    let write = h.lake.execute(&write_sql, &[]);
    tokio::pin!(write);
    let drop = client.execute(&drop_sql, &[]);
    tokio::pin!(drop);

    // Start the first statement, wait until the gate holds it, then start the
    // second and wait until it is blocked by the first one's metadata backend.
    let mut problems = Vec::new();
    let barrier = async {
        match order {
            Order::WriterFirst => {
                tokio::select! {
                    result = &mut write => anyhow::bail!("the write finished before the gate: {result:?}"),
                    held = gate.held() => held.context("the write never reached its partition insert")?,
                }
                let files = h.files_since(&baseline).await?;
                let holder = gate.held_backend().await?;
                tokio::select! {
                    result = &mut drop => Ok::<_, anyhow::Error>((files, Some(result))),
                    waiting = h.wait_for_metadata_blocker(holder) => {
                        waiting.context("the DROP neither finished nor waited for the writer")?;
                        Ok((files, None))
                    }
                }
            }
            Order::DropFirst => {
                tokio::select! {
                    result = &mut drop => anyhow::bail!("the DROP finished before the gate: {result:?}"),
                    held = gate.held() => held.context("the DROP never reached its cascade")?,
                }
                let holder = gate.held_backend().await?;
                tokio::select! {
                    result = &mut write => anyhow::bail!("the write finished while the DROP was held: {result:?}"),
                    waiting = h.wait_for_metadata_blocker(holder) => {
                        waiting.context("the write never waited for the DROP")?;
                    }
                }
                // The write waits at its publication, after its files exist.
                Ok((h.files_since(&baseline).await?, None))
            }
        }
    }
    .await;
    let released = gate.release().await;
    let (write_result, drop_result) = if barrier.is_ok() && released.is_ok() {
        let (write_result, drop_result) = tokio::join!(&mut write, async {
            match &barrier {
                Ok((_, Some(_))) => None,
                _ => Some((&mut drop).await),
            }
        });
        (Some(write_result), drop_result)
    } else {
        (None, None)
    };
    gate.remove().await?;
    released?;
    let (written, early_drop) = barrier?;
    ensure!(
        !written.is_empty(),
        "the writer was held before it wrote a file"
    );
    let write_result =
        write_result.ok_or_else(|| anyhow!("the write was not awaited"))?;
    let drop_result = match (early_drop, drop_result) {
        (Some(result), _) => {
            problems.push("the DROP did not wait for the held writer".to_owned());
            result
        }
        (None, Some(result)) => result,
        (None, None) => anyhow::bail!("the DROP was not awaited"),
    };

    let outcome = Outcome::of(&write_result);
    eprintln!(
        "  case={} order={order:?} write={:?} drop={:?} written={written:?}",
        case.name,
        write_result.as_ref().map_err(Failure::from),
        drop_result.as_ref().map_err(Failure::from),
    );
    if let Err(error) = &drop_result {
        problems.push(format!("DROP failed: {}", Failure::from(error)));
    }
    // The writer that loses to a DROP is told its table is gone, not to
    // retry a conflict.
    match (order, &outcome) {
        (Order::WriterFirst, Outcome::Committed) => {}
        (Order::DropFirst, Outcome::Aborted(code)) if code == "42P01" => {}
        _ => problems.push(format!("write outcome {outcome:?}")),
    }
    if let Err(error) = h.assert_dropped(&identity).await {
        problems.push(format!("{error:#}"));
    }
    // The DROP keeps the files already written; an aborted writer deletes its own.
    let left = h.files_since(&baseline).await?;
    let expected: BTreeSet<String> = match outcome {
        Outcome::Committed => written.clone(),
        _ => BTreeSet::new(),
    };
    if left != expected {
        problems.push(format!("files left {left:?}, expected {expected:?}"));
    }
    if let Outcome::Aborted(_) = outcome {
        // Nothing of the table is left to commit to, so only the loser's
        // files are checked; the old identity's rows are covered above.
        if let Err(error) = h
            .reconcile(
                &baseline,
                &[Writer::new("writer", outcome.clone(), written)],
            )
            .await
        {
            problems.push(format!("{error:#}"));
        }
    }
    Ok(problems)
}
