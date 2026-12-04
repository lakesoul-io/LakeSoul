// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The per-writer checks report each kind of leftover they exist for.
//!
//! A committed INSERT gives a table whose files and commits agree, and the
//! checks accept it. Each case then plants one inconsistency, or describes a
//! writer the table contradicts, and requires the report to name it.

use std::collections::BTreeSet;
use std::path::PathBuf;

use anyhow::{Context, Result, bail, ensure};

use crate::support::{self, Harness, Outcome, TableBaseline, Writer};

const TABLE: &str = "writer_checked";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_check_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(&format!(
                    "CREATE TABLE {TABLE} (id INTEGER NOT NULL, part INTEGER NOT NULL) \
                     PARTITIONED BY (part)"
                ))
                .await?;
            let identity = h.table_identity(TABLE).await?;
            let baseline = h.table_baseline(&identity).await?;
            h.lake
                .batch_execute(&format!("INSERT INTO {TABLE} VALUES (10, 1), (20, 2)"))
                .await?;
            let written = h.files_since(&baseline).await?;
            ensure!(
                written.len() == 2,
                "expected one file per partition, got {written:?}"
            );
            let committed = Writer::new("W", Outcome::Committed, written.clone());
            h.reconcile(&baseline, std::slice::from_ref(&committed))
                .await
                .context("a committed INSERT is consistent")?;

            orphan_file(h, &baseline, &committed).await?;
            aborted_writer_leftovers(h, &baseline, &written).await?;
            unknown_writer_partly_published(h, &baseline, &committed).await
        })
    })
    .await
}

fn table_file(h: &Harness, relative: &str) -> PathBuf {
    h.warehouse_dir
        .join(&h.lake_namespace)
        .join(TABLE)
        .join(relative)
}

/// The partition directory of `written`'s file for `partition`.
fn partition_of<'a>(written: &'a BTreeSet<String>, partition: &str) -> Result<&'a str> {
    written
        .iter()
        .find(|path| path.starts_with(&format!("{partition}/")))
        .map(String::as_str)
        .with_context(|| format!("no written file under {partition}: {written:?}"))
}

/// `reconcile` must fail and name every one of `expected`.
async fn ensure_reported(
    h: &Harness,
    baseline: &TableBaseline,
    writers: &[Writer],
    expected: &[String],
) -> Result<()> {
    match h.reconcile(baseline, writers).await {
        Ok(()) => bail!("reconcile accepted the table, expected {expected:?}"),
        Err(error) => {
            let error = format!("{error:#}");
            for problem in expected {
                ensure!(
                    error.contains(problem.as_str()),
                    "expected `{problem}` in: {error}"
                );
            }
            Ok(())
        }
    }
}

/// A file no commit adds, whether no writer claims it or one claims to have
/// committed it.
async fn orphan_file(
    h: &Harness,
    baseline: &TableBaseline,
    committed: &Writer,
) -> Result<()> {
    let source = partition_of(&committed.attempted, "part=1")?;
    let orphan = "part=1/planted-orphan.parquet".to_owned();
    std::fs::copy(table_file(h, source), table_file(h, &orphan))?;
    let unclaimed = ensure_reported(
        h,
        baseline,
        std::slice::from_ref(committed),
        &[format!("no committed commit adds file {orphan}")],
    )
    .await;
    let claimant = Writer::new("C", Outcome::Committed, BTreeSet::from([orphan.clone()]));
    let claimed = ensure_reported(
        h,
        baseline,
        &[committed.clone(), claimant],
        &[format!(
            "C committed file {orphan}, but no committed commit adds it"
        )],
    )
    .await;
    std::fs::remove_file(table_file(h, &orphan))?;
    unclaimed.context("a file no writer claims")?;
    claimed.context("a file a committed writer claims")?;
    h.reconcile(baseline, std::slice::from_ref(committed))
        .await?;
    eprintln!("PASS case=writer-check-orphan-file");
    Ok(())
}

/// A writer reported as aborted whose files are on disk and in a commit.
async fn aborted_writer_leftovers(
    h: &Harness,
    baseline: &TableBaseline,
    written: &BTreeSet<String>,
) -> Result<()> {
    let file = partition_of(written, "part=1")?;
    ensure_reported(
        h,
        baseline,
        &[Writer::new(
            "A",
            Outcome::Aborted("40001".to_owned()),
            written.clone(),
        )],
        &[
            format!("A aborted (40001) but left file {file}"),
            format!("A aborted (40001) but a data_commit_info row lists {file}"),
        ],
    )
    .await?;
    eprintln!("PASS case=writer-check-aborted-leftovers");
    Ok(())
}

/// A writer with an unknown outcome whose files are only partly published.
async fn unknown_writer_partly_published(
    h: &Harness,
    baseline: &TableBaseline,
    committed: &Writer,
) -> Result<()> {
    let published = partition_of(&committed.attempted, "part=1")?.to_owned();
    let unpublished = "part=2/planted-unpublished.parquet".to_owned();
    std::fs::copy(table_file(h, &published), table_file(h, &unpublished))?;
    let unknown = Writer::new(
        "U",
        Outcome::Unknown,
        BTreeSet::from([published, unpublished.clone()]),
    );
    let reported = ensure_reported(
        h,
        baseline,
        &[unknown],
        &["U's unknown outcome is partly published".to_owned()],
    )
    .await;
    std::fs::remove_file(table_file(h, &unpublished))?;
    reported?;
    eprintln!("PASS case=writer-check-unknown-partly-published");
    Ok(())
}
