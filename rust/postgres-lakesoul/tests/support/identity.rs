// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Table identities captured while a table exists.
//!
//! A DROP removes the `table_info` row that partition, commit and index rows
//! are usually found through, so a count that joins through it reports zero
//! even when those rows survived. These checks look rows up by the id and
//! path captured before the DROP instead.

use std::fmt;

use anyhow::{Context, Result, ensure};
use lakesoul_metadata::index_catalog::normalize_index_prefix;

use super::{Harness, OPERATION_TIMEOUT, bounded};

/// One table as it was when captured. A same-name table created later has
/// another id and the same path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableIdentity {
    pub table_id: String,
    pub table_path: String,
    /// `index_shard` rows under the table's path when it was captured. They
    /// stay this identity's even after a same-path table replaces it.
    pub shard_ids: Vec<i64>,
}

/// Metadata rows that name one [`TableIdentity`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IdentityRows {
    pub table_info: i64,
    pub table_name_id: i64,
    pub table_path_id: i64,
    pub partition_info: i64,
    pub data_commit_info: i64,
    /// Shards with a captured id, plus shards under the table's path while no
    /// other table has that path.
    pub index_shard: i64,
}

impl IdentityRows {
    /// A created table that holds no data and no index.
    pub const REGISTERED: Self = Self {
        table_info: 1,
        table_name_id: 1,
        table_path_id: 1,
        partition_info: 0,
        data_commit_info: 0,
        index_shard: 0,
    };

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl fmt::Display for IdentityRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "table_info={} table_name_id={} table_path_id={} partition_info={} \
             data_commit_info={} index_shard={}",
            self.table_info,
            self.table_name_id,
            self.table_path_id,
            self.partition_info,
            self.data_commit_info,
            self.index_shard
        )
    }
}

/// The prefix every index shard under `path` starts with, as the drop path
/// matches it; `None` when the path normalizes to nothing.
pub(super) fn shard_prefix(path: &str) -> Option<String> {
    let normalized = normalize_index_prefix(path);
    let normalized = normalized.trim_end_matches('/');
    (!normalized.is_empty()).then(|| format!("{normalized}/"))
}

impl Harness {
    /// Capture `table` of the suite namespace while it exists.
    ///
    /// Teardown also checks the captured id, so a table dropped mid-run that
    /// left rows behind still fails the run.
    pub async fn table_identity(&self, table: &str) -> Result<TableIdentity> {
        let identity = bounded(OPERATION_TIMEOUT, "capture table identity", async {
            let row = self
                .reference
                .query_opt(
                    "SELECT table_id, table_path FROM public.table_info \
                     WHERE table_namespace = $1 AND table_name = $2",
                    &[&self.lake_namespace, &table],
                )
                .await?
                .with_context(|| {
                    format!("no table_info row for {}.{table}", self.lake_namespace)
                })?;
            let table_id: String = row.try_get(0)?;
            let table_path: String = row.try_get(1)?;
            let shard_ids = match shard_prefix(&table_path) {
                Some(prefix) => self
                    .reference
                    .query(
                        "SELECT shard_id FROM public.index_shard \
                         WHERE left(index_prefix, length($1)) = $1 ORDER BY shard_id",
                        &[&prefix],
                    )
                    .await?
                    .iter()
                    .map(|row| row.try_get(0))
                    .collect::<std::result::Result<_, _>>()?,
                None => Vec::new(),
            };
            Ok::<_, anyhow::Error>(TableIdentity {
                table_id,
                table_path,
                shard_ids,
            })
        })
        .await?;
        self.record_table_ids(&self.lake_namespace, [identity.table_id.clone()]);
        Ok(identity)
    }

    /// Rows that still name `identity`, found by its id and path rather than
    /// through a live `table_info` row.
    pub async fn identity_rows(&self, identity: &TableIdentity) -> Result<IdentityRows> {
        // A path that normalizes to nothing matches no shard by prefix.
        let prefix = shard_prefix(&identity.table_path).unwrap_or_default();
        let row = bounded(
            OPERATION_TIMEOUT,
            "count rows of a table identity",
            self.reference.query_one(
                "SELECT
                     (SELECT count(*) FROM public.table_info WHERE table_id = $1),
                     (SELECT count(*) FROM public.table_name_id WHERE table_id = $1),
                     (SELECT count(*) FROM public.table_path_id WHERE table_id = $1),
                     (SELECT count(*) FROM public.partition_info WHERE table_id = $1),
                     (SELECT count(*) FROM public.data_commit_info WHERE table_id = $1),
                     (SELECT count(*) FROM public.index_shard
                      WHERE shard_id = ANY($3)
                         OR ($2 <> '' AND left(index_prefix, length($2)) = $2
                             AND NOT EXISTS (SELECT 1 FROM public.table_info
                                             WHERE table_path = $4 AND table_id <> $1)))",
                &[
                    &identity.table_id,
                    &prefix,
                    &identity.shard_ids,
                    &identity.table_path,
                ],
            ),
        )
        .await?;
        Ok(IdentityRows {
            table_info: row.try_get(0)?,
            table_name_id: row.try_get(1)?,
            table_path_id: row.try_get(2)?,
            partition_info: row.try_get(3)?,
            data_commit_info: row.try_get(4)?,
            index_shard: row.try_get(5)?,
        })
    }

    /// Insert a `partition_info` row for `table_id`, standing in for one a
    /// DROP cascade should have removed, so a self-test can prove a check
    /// reports it. The insert fires metadata triggers, hence the connection
    /// on the default search path.
    pub async fn leave_partition_row(&self, table_id: &str) -> Result<()> {
        self.connect_metadata()
            .await?
            .execute(
                "INSERT INTO public.partition_info \
                 (table_id, partition_desc, version, commit_op, snapshot) \
                 VALUES ($1, '-5', 0, 'AppendCommit', '{}')",
                &[&table_id],
            )
            .await
            .with_context(|| format!("leave a partition row under {table_id}"))?;
        Ok(())
    }

    /// No metadata row names `identity` any more.
    pub async fn assert_dropped(&self, identity: &TableIdentity) -> Result<()> {
        let rows = self.identity_rows(identity).await?;
        ensure!(
            rows.is_empty(),
            "dropped table {} at {} left rows: {rows}",
            identity.table_id,
            identity.table_path
        );
        Ok(())
    }

    /// Remember table ids of `namespace` for teardown's residue check.
    pub(super) fn record_table_ids(
        &self,
        namespace: &str,
        table_ids: impl IntoIterator<Item = String>,
    ) {
        let mut recorded = self.state.table_ids.lock();
        for table_id in table_ids {
            recorded.insert((namespace.to_owned(), table_id));
        }
    }
}
