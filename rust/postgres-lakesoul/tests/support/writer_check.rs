// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A table's files and commits, checked writer by writer after writers ran.
//!
//! A writer that aborted must leave nothing behind. A committed writer must
//! be published in full. A writer whose outcome is unknown must be either
//! published in full or not at all, with its files kept. Once a concurrent
//! winner has legitimately changed the table, comparing all metadata before
//! and after cannot say any of this. So these checks attribute every file to
//! the baseline, to a committed commit, or to a writer.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail, ensure};

use super::{Harness, OPERATION_TIMEOUT, TableIdentity, bounded};

/// Directories under a table that hold index files rather than data files.
const INDEX_DIRECTORIES: &[&str] = &["_vector_index", "_text_index"];

/// How a writer's statement ended, as its client saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    /// It succeeded without changing a row (`INSERT 0`, `UPDATE 0`,
    /// `DELETE 0`): any file it wrote must be discarded, as for an abort.
    Unchanged,
    /// A definite abort, with its SQLSTATE.
    Aborted(String),
    /// `40003`, or an error without a SQLSTATE: the write may or may not be
    /// published.
    Unknown,
}

impl Outcome {
    pub fn of<T>(result: &std::result::Result<T, tokio_postgres::Error>) -> Self {
        match result {
            Ok(_) => Self::Committed,
            Err(error) => Self::of_error(error),
        }
    }

    /// Like [`Outcome::of`], for a statement that reports a row count: a
    /// success that changed no row is [`Outcome::Unchanged`].
    pub fn of_rows(result: &std::result::Result<u64, tokio_postgres::Error>) -> Self {
        match result {
            Ok(0) => Self::Unchanged,
            Ok(_) => Self::Committed,
            Err(error) => Self::of_error(error),
        }
    }

    fn of_error(error: &tokio_postgres::Error) -> Self {
        match error.code().map(|code| code.code()) {
            None | Some("40003") => Self::Unknown,
            Some(code) => Self::Aborted(code.to_owned()),
        }
    }
}

/// One writer and the data files it wrote, relative to the table directory.
#[derive(Clone, Debug)]
pub struct Writer {
    pub label: String,
    pub outcome: Outcome,
    /// Empty when nothing held the writer while its files could be seen.
    pub attempted: BTreeSet<String>,
}

impl Writer {
    pub fn new(label: &str, outcome: Outcome, attempted: BTreeSet<String>) -> Self {
        Self {
            label: label.to_owned(),
            outcome,
            attempted,
        }
    }
}

/// A table before its writers ran.
#[derive(Clone, Debug)]
pub struct TableBaseline {
    identity: TableIdentity,
    directory: PathBuf,
    files: BTreeMap<String, Vec<u8>>,
    commits: BTreeSet<String>,
}

/// One `file_ops` entry of one `data_commit_info` row.
struct FileOp {
    commit_id: String,
    committed: bool,
    path: String,
    add: bool,
}

/// What the metadata says about one table's commits.
struct Commits {
    ops: Vec<FileOp>,
    /// Commits named by any `partition_info` snapshot.
    published: BTreeSet<String>,
    /// Commits named by each partition's latest snapshot.
    live: BTreeSet<String>,
    uncommitted: Vec<String>,
}

fn table_directory(identity: &TableIdentity) -> Result<PathBuf> {
    let path = identity.table_path.trim_end_matches('/');
    let local = match path.strip_prefix("file://") {
        Some(local) => local,
        None if path.starts_with('/') => path,
        None => bail!("writer checks need a local table path, got {path}"),
    };
    Ok(PathBuf::from(local))
}

/// `path` relative to the table `directory`; unchanged when outside it.
fn relative(directory: &Path, path: &str) -> String {
    let path = path.strip_prefix("file://").unwrap_or(path);
    Path::new(path)
        .strip_prefix(directory)
        .map(|relative| relative.to_string_lossy().into_owned())
        .unwrap_or_else(|_| path.to_owned())
}

/// Data files under `directory` with their bytes, without index directories.
fn data_files(directory: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    if !directory.exists() {
        return Ok(BTreeMap::new());
    }
    super::state::snapshot_files(directory, directory, &mut files)?;
    Ok(files
        .into_iter()
        .filter(|(path, _)| {
            !path.components().any(|component| {
                INDEX_DIRECTORIES
                    .contains(&component.as_os_str().to_string_lossy().as_ref())
            })
        })
        .filter_map(|(path, bytes)| {
            bytes.map(|bytes| (path.to_string_lossy().into_owned(), bytes))
        })
        .collect())
}

impl Harness {
    /// Capture `identity`'s files and committed commits before writers run.
    pub async fn table_baseline(
        &self,
        identity: &TableIdentity,
    ) -> Result<TableBaseline> {
        let directory = table_directory(identity)?;
        let files = data_files(&directory)?;
        let commits = self
            .commits(identity, &directory)
            .await?
            .ops
            .into_iter()
            .filter(|op| op.committed)
            .map(|op| op.commit_id)
            .collect();
        Ok(TableBaseline {
            identity: identity.clone(),
            directory,
            files,
            commits,
        })
    }

    /// Data files that were not in `baseline`, relative to the table
    /// directory. Taken while a writer is held, these are the files it wrote.
    pub async fn files_since(
        &self,
        baseline: &TableBaseline,
    ) -> Result<BTreeSet<String>> {
        Ok(data_files(&baseline.directory)?
            .into_keys()
            .filter(|path| !baseline.files.contains_key(path))
            .collect())
    }

    /// Data files that are in neither `baseline` nor `seen`: what a writer
    /// wrote after the writers whose files are `seen`.
    pub async fn new_files(
        &self,
        baseline: &TableBaseline,
        seen: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .files_since(baseline)
            .await?
            .difference(seen)
            .cloned()
            .collect())
    }

    /// Check the table against `baseline` and each writer's outcome.
    ///
    /// Every data file is in the baseline with its bytes unchanged, is added
    /// by a published commit (committed and named by a partition snapshot),
    /// or belongs to a writer whose outcome is unknown; every file a live
    /// snapshot adds exists; no `data_commit_info` row stays uncommitted. A
    /// committed writer's files are in new, published commits. An aborted
    /// writer's files, and those of a writer that changed no row, are gone
    /// from disk and from every commit. An unknown writer's files are kept,
    /// and either all or none of them are published.
    pub async fn reconcile(
        &self,
        baseline: &TableBaseline,
        writers: &[Writer],
    ) -> Result<()> {
        let files = data_files(&baseline.directory)?;
        let commits = self
            .commits(&baseline.identity, &baseline.directory)
            .await?;
        let mut problems = Vec::new();

        if !commits.uncommitted.is_empty() {
            problems.push(format!(
                "uncommitted data_commit_info rows remain: {:?}",
                commits.uncommitted
            ));
        }
        // Every add op, by path: its commit and whether that row is committed.
        let adds: BTreeMap<&str, (&str, bool)> = commits
            .ops
            .iter()
            .filter(|op| op.add)
            .map(|op| (op.path.as_str(), (op.commit_id.as_str(), op.committed)))
            .collect();
        // The commit that publishes `path`: committed, and named by a
        // partition snapshot.
        let published_by = |path: &str| {
            adds.get(path)
                .filter(|(commit, committed)| {
                    *committed && commits.published.contains(*commit)
                })
                .map(|(commit, _)| *commit)
        };
        for (path, bytes) in &baseline.files {
            match files.get(path) {
                None => problems.push(format!("baseline file {path} is gone")),
                Some(now) if now != bytes => {
                    problems.push(format!("baseline file {path} changed"))
                }
                Some(_) => {}
            }
        }
        // A writer whose outcome is unknown keeps its files whether or not
        // they were published; its own check below decides.
        let kept: BTreeSet<&str> = writers
            .iter()
            .filter(|writer| writer.outcome == Outcome::Unknown)
            .flat_map(|writer| writer.attempted.iter().map(String::as_str))
            .collect();
        for path in files.keys() {
            if baseline.files.contains_key(path)
                || kept.contains(path.as_str())
                || published_by(path).is_some()
            {
                continue;
            }
            match adds.get(path.as_str()) {
                Some((commit, true)) => problems.push(format!(
                    "file {path} is in commit {commit}, which no partition snapshot names"
                )),
                _ => problems.push(format!("no published commit adds file {path}")),
            }
        }
        let deleted_live: BTreeSet<&str> = commits
            .ops
            .iter()
            .filter(|op| !op.add && commits.live.contains(&op.commit_id))
            .map(|op| op.path.as_str())
            .collect();
        for op in &commits.ops {
            if op.add
                && commits.live.contains(&op.commit_id)
                && !deleted_live.contains(op.path.as_str())
                && !files.contains_key(&op.path)
            {
                problems.push(format!(
                    "file {} of live commit {} is missing",
                    op.path, op.commit_id
                ));
            }
        }

        for writer in writers {
            let label = &writer.label;
            let discarded = match &writer.outcome {
                Outcome::Committed => {
                    for path in &writer.attempted {
                        match published_by(path) {
                            None => problems.push(format!(
                                "{label} committed file {path}, but no published commit adds it"
                            )),
                            Some(commit) if baseline.commits.contains(commit) => problems.push(
                                format!("{label}'s file {path} is in commit {commit}, which predates it"),
                            ),
                            Some(_) => {}
                        }
                        if !files.contains_key(path) {
                            problems.push(format!(
                                "{label} committed, but its file {path} is gone"
                            ));
                        }
                    }
                    None
                }
                Outcome::Aborted(code) => Some(format!("aborted ({code})")),
                Outcome::Unchanged => Some("changed no row".to_owned()),
                Outcome::Unknown => {
                    let published: BTreeSet<&String> = writer
                        .attempted
                        .iter()
                        .filter(|path| published_by(path).is_some())
                        .collect();
                    if !published.is_empty() && published.len() != writer.attempted.len()
                    {
                        problems.push(format!(
                            "{label}'s unknown outcome is partly published: {published:?} of {:?}",
                            writer.attempted
                        ));
                    }
                    for path in &writer.attempted {
                        if !files.contains_key(path) {
                            problems.push(format!(
                                "{label}'s outcome is unknown, but its file {path} was deleted"
                            ));
                        }
                    }
                    None
                }
            };
            // An aborted writer, or one that changed no row, leaves nothing.
            if let Some(reason) = discarded {
                for path in &writer.attempted {
                    if files.contains_key(path) {
                        problems.push(format!("{label} {reason} but left file {path}"));
                    }
                    if commits.ops.iter().any(|op| op.path == *path) {
                        problems.push(format!(
                            "{label} {reason} but a data_commit_info row lists {path}"
                        ));
                    }
                }
            }
        }
        ensure!(
            problems.is_empty(),
            "table {} at {}: {}",
            baseline.identity.table_id,
            baseline.identity.table_path,
            problems.join("; ")
        );
        Ok(())
    }

    /// The first partition version whose snapshot names the commit that adds
    /// `path` (relative to the table directory), if any does.
    pub async fn publication_version(
        &self,
        baseline: &TableBaseline,
        path: &str,
    ) -> Result<Option<i32>> {
        let commits = self
            .commits(&baseline.identity, &baseline.directory)
            .await?;
        let Some(op) = commits.ops.iter().find(|op| op.add && op.path == path) else {
            return Ok(None);
        };
        let row = self
            .reference
            .query_one(
                "SELECT min(version) FROM public.partition_info \
                 WHERE table_id = $1 AND $2::text::uuid = ANY(snapshot)",
                &[&baseline.identity.table_id, &op.commit_id],
            )
            .await?;
        Ok(row.try_get(0)?)
    }

    async fn commits(
        &self,
        identity: &TableIdentity,
        directory: &Path,
    ) -> Result<Commits> {
        bounded(OPERATION_TIMEOUT, "read commits of a table", async {
            let ops = self
                .reference
                .query(
                    "SELECT d.commit_id::text, d.committed, (op).path, (op).file_op \
                     FROM public.data_commit_info d \
                     CROSS JOIN LATERAL unnest(d.file_ops) AS op \
                     WHERE d.table_id = $1",
                    &[&identity.table_id],
                )
                .await?
                .iter()
                .map(|row| {
                    let path: String = row.try_get(2)?;
                    let op: String = row.try_get(3)?;
                    Ok(FileOp {
                        commit_id: row.try_get(0)?,
                        committed: row.try_get(1)?,
                        path: relative(directory, &path),
                        add: op == "add",
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let ids = |rows: Vec<tokio_postgres::Row>| {
                rows.iter()
                    .map(|row| row.try_get::<_, String>(0))
                    .collect::<std::result::Result<BTreeSet<_>, _>>()
            };
            let published = ids(self
                .reference
                .query(
                    "SELECT DISTINCT unnest(snapshot)::text FROM public.partition_info \
                     WHERE table_id = $1",
                    &[&identity.table_id],
                )
                .await?)?;
            let live = ids(self
                .reference
                .query(
                    "SELECT DISTINCT unnest(snapshot)::text FROM ( \
                         SELECT DISTINCT ON (partition_desc) snapshot \
                         FROM public.partition_info WHERE table_id = $1 \
                         ORDER BY partition_desc, version DESC) latest",
                    &[&identity.table_id],
                )
                .await?)?;
            let uncommitted = self
                .reference
                .query(
                    "SELECT commit_id::text FROM public.data_commit_info \
                     WHERE table_id = $1 AND NOT committed ORDER BY commit_id",
                    &[&identity.table_id],
                )
                .await?
                .iter()
                .map(|row| row.try_get(0))
                .collect::<std::result::Result<_, _>>()?;
            Ok::<_, anyhow::Error>(Commits {
                ops,
                published,
                live,
                uncommitted,
            })
        })
        .await
    }
}
