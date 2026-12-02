// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Concurrent single-key writes retried on serialization failures.

use anyhow::{Context, Result, ensure};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;

use super::Harness;

impl Harness {
    /// Commit `statement` once per key, all keys concurrently, each on its
    /// own LakeSoul connection, retrying keys that fail with `40001` until
    /// every key has committed. Returns how many statements conflicted.
    ///
    /// Each round runs every pending key at once. A conflict means another
    /// statement of the round published first, so each round must have a
    /// winner, and `keys.len()` rounds always suffice. Every committed
    /// statement must report exactly one row; any other error fails the
    /// caller. `params` gives the statement's `BIGINT` parameters for a key.
    pub async fn commit_keys_retrying_conflicts(
        &self,
        what: &str,
        statement: &str,
        keys: &[i64],
        params: impl Fn(i64) -> Vec<i64>,
    ) -> Result<usize> {
        let clients =
            futures::future::try_join_all(keys.iter().map(|_| self.connect_lake()))
                .await
                .with_context(|| format!("connect {} {what} clients", keys.len()))?;
        let mut pending = (0..keys.len()).collect::<Vec<_>>();
        let mut conflicts = 0;
        for round in 1..=keys.len() {
            if pending.is_empty() {
                break;
            }
            let results = futures::future::join_all(pending.iter().map(|&index| {
                let values = params(keys[index]);
                let client = &clients[index];
                async move {
                    let values = values
                        .iter()
                        .map(|value| value as &(dyn ToSql + Sync))
                        .collect::<Vec<_>>();
                    (index, client.execute(statement, &values).await)
                }
            }))
            .await;
            let mut retry = Vec::new();
            for (index, result) in results {
                let key = keys[index];
                match result {
                    Ok(rows) => {
                        ensure!(rows == 1, "{what} of key {key} reported {rows} rows")
                    }
                    Err(error)
                        if error.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE) =>
                    {
                        retry.push(index)
                    }
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!("{what} of key {key} in round {round}")
                        });
                    }
                }
            }
            ensure!(
                retry.len() < pending.len(),
                "{what}: round {round} had no winner: {:?}",
                retry.iter().map(|&index| keys[index]).collect::<Vec<_>>()
            );
            conflicts += retry.len();
            pending = retry;
        }
        ensure!(
            pending.is_empty(),
            "{what}: keys never committed: {:?}",
            pending.iter().map(|&index| keys[index]).collect::<Vec<_>>()
        );
        Ok(conflicts)
    }
}
