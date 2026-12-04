// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Writers that lose because the partition head moved before they read it
//! ([`crate::write_race`]).
//!
//! A is held at the metadata `Parse` of the statement that reads the
//! partition head. It has locked its table identity row (`FOR SHARE`) but has
//! not yet read the version. B commits to the same partition, then A reads a
//! head newer than the snapshot it planned from and fails with the "snapshot
//! conflict" `40001`. The next-version unique-key branch, where both read the
//! same head and race on its successor, is what `insert_race_contract`
//! proves; each branch must abort cleanly on its own.
//!
//! These cases prove the branch, so they require it rather than also allowing
//! PostgreSQL's outcome: a retry then succeeds.

use anyhow::Result;

use crate::support;
use crate::write_race::{
    Case, Hold, READ_PARTITION_HEAD, applied, retried, row, run_cases, version_moved,
};

const KEYED: &str = "(id BIGINT PRIMARY KEY, val BIGINT)";

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "insert-version-moved",
            table: "moved_insert",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::Statement(READ_PARTITION_HEAD),
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && version_moved(&o.a)
                    && retried(o, Ok(1))
                    && o.rows == [row(&[0, 0]), row(&[1, 1]), row(&[2, 2])]
            },
            expectation: "A 40001 (version moved), INSERT 1 on retry; rows 0, 1, 2",
        },
        Case {
            name: "update-version-moved",
            table: "moved_update",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0), (1, 0)"),
            a: "UPDATE {t} SET val = val + 1 WHERE id = 0",
            b: "UPDATE {t} SET val = 10 WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::Statement(READ_PARTITION_HEAD),
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && version_moved(&o.a)
                    && retried(o, Ok(1))
                    && o.rows == [row(&[0, 1]), row(&[1, 10])]
            },
            expectation: "A 40001 (version moved), UPDATE 1 on retry; rows (0, 1), (1, 10)",
        },
        Case {
            name: "delete-version-moved",
            table: "moved_delete",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0), (1, 0)"),
            a: "DELETE FROM {t} WHERE id = 0",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::Statement(READ_PARTITION_HEAD),
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && version_moved(&o.a)
                    && retried(o, Ok(1))
                    && o.rows == [row(&[1, 0]), row(&[2, 2])]
            },
            expectation: "A 40001 (version moved), DELETE 1 on retry; rows (1, 0), (2, 2)",
        },
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_moved_races() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { run_cases(h, &cases()).await })).await
}
