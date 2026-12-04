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
            detached_commit(h, &baseline, &committed).await?;
            aborted_writer_leftovers(h, &baseline, &written).await?;
            unknown_writer_kept_unpublished(h, &baseline, &committed).await?;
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
        &[format!("no published commit adds file {orphan}")],
    )
    .await;
    let claimant = Writer::new("C", Outcome::Committed, BTreeSet::from([orphan.clone()]));
    let claimed = ensure_reported(
        h,
        baseline,
        &[committed.clone(), claimant],
        &[format!(
            "C committed file {orphan}, but no published commit adds it"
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
    // A success that changed no row must discard its files the same way.
    ensure_reported(
        h,
        baseline,
        &[Writer::new("Z", Outcome::Unchanged, written.clone())],
        &[
            format!("Z changed no row but left file {file}"),
            format!("Z changed no row but a data_commit_info row lists {file}"),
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

/// A file listed only by a committed `data_commit_info` row that no partition
/// snapshot names is not published.
async fn detached_commit(
    h: &Harness,
    baseline: &TableBaseline,
    committed: &Writer,
) -> Result<()> {
    let source = partition_of(&committed.attempted, "part=1")?;
    let detached = "part=1/planted-detached.parquet".to_owned();
    std::fs::copy(table_file(h, source), table_file(h, &detached))?;
    // The row names the file the way the table's own commits do.
    let listed: String = h
        .reference
        .query_one(
            "SELECT (op).path FROM public.data_commit_info d \
             CROSS JOIN LATERAL unnest(d.file_ops) AS op \
             WHERE d.table_id = (SELECT table_id FROM public.table_info \
                                 WHERE table_namespace = $1 AND table_name = $2) \
               AND (op).path LIKE '%' || $3",
            &[&h.lake_namespace, &TABLE, &source],
        )
        .await?
        .get(0);
    let path = listed.replace(source, &detached);
    let commit = uuid::Uuid::new_v4().to_string();
    let metadata = h.connect_metadata().await?;
    metadata
        .execute(
            "INSERT INTO public.data_commit_info \
             (table_id, partition_desc, commit_id, file_ops, commit_op, timestamp, committed, domain) \
             SELECT table_id, 'part=1', $3::text::uuid, \
                    ARRAY[ROW($4::text, 'add', 1, '')::data_file_op], 'AppendCommit', 0, true, domain \
             FROM public.table_info WHERE table_namespace = $1 AND table_name = $2",
            &[&h.lake_namespace, &TABLE, &commit, &path],
        )
        .await
        .context("insert a committed row no snapshot names")?;
    let unclaimed = ensure_reported(
        h,
        baseline,
        std::slice::from_ref(committed),
        &[format!(
            "file {detached} is in commit {commit}, which no partition snapshot names"
        )],
    )
    .await;
    let claimant =
        Writer::new("C", Outcome::Committed, BTreeSet::from([detached.clone()]));
    let claimed = ensure_reported(
        h,
        baseline,
        &[committed.clone(), claimant],
        &[format!(
            "C committed file {detached}, but no published commit adds it"
        )],
    )
    .await;
    metadata
        .execute(
            "DELETE FROM public.data_commit_info WHERE commit_id = $1::text::uuid",
            &[&commit],
        )
        .await?;
    std::fs::remove_file(table_file(h, &detached))?;
    unclaimed.context("a file only a detached commit lists")?;
    claimed.context("a committed writer's file only a detached commit lists")?;
    h.reconcile(baseline, std::slice::from_ref(committed))
        .await?;
    eprintln!("PASS case=writer-check-detached-commit");
    Ok(())
}

/// A writer with an unknown outcome that published nothing keeps its files,
/// and the check accepts them.
async fn unknown_writer_kept_unpublished(
    h: &Harness,
    baseline: &TableBaseline,
    committed: &Writer,
) -> Result<()> {
    let source = partition_of(&committed.attempted, "part=2")?.to_owned();
    let kept = "part=2/planted-kept.parquet".to_owned();
    std::fs::copy(table_file(h, &source), table_file(h, &kept))?;
    let unknown = Writer::new("U", Outcome::Unknown, BTreeSet::from([kept.clone()]));
    let accepted = h
        .reconcile(baseline, &[committed.clone(), unknown])
        .await
        .context("an unknown writer's kept, unpublished files are accepted");
    std::fs::remove_file(table_file(h, &kept))?;
    accepted?;
    eprintln!("PASS case=writer-check-unknown-kept-unpublished");
    Ok(())
}
