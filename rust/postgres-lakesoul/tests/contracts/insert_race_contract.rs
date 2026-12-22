// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Autocommit `INSERT` races between two writers on one table
//! ([`crate::write_race`]).
//!
//! A plain `INSERT` into a primary-key table is insert-only. It checks its
//! keys against the snapshot it planned from and publishes with a strict
//! partition version check. A writer that loses the version race therefore
//! fails with `40001` even for a key nobody else wrote. A retry then inserts
//! the row, or answers `23505` when the winner holds the key. PostgreSQL
//! would commit both distinct keys, and make a same-key loser wait and answer
//! `23505`; those outcomes are allowed too. Writers to different partitions
//! do not race, and an append to a table without a primary key retries a lost
//! version race itself, so both of its writers commit.
//!
//! A is held at its partition insert, after it read the partition version, so
//! a loss here is the next-version unique-key branch of the publication; the
//! hold position fixes the branch, and the wire contract is SQLSTATE `40001`.

use anyhow::Result;

use crate::support;
use crate::write_race::{Case, Hold, applied, failed, ok, retried, row, run_cases};

const KEYED: &str = "(id BIGINT PRIMARY KEY, val BIGINT)";
const APPEND: &str = "(id BIGINT, val BIGINT)";

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "pk-distinct-keys",
            table: "ins_distinct",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && (applied(&o.a) || (failed(&o.a, "40001") && retried(o, Ok(1))))
                    && o.rows == [row(&[0, 0]), row(&[1, 1]), row(&[2, 2])]
            },
            expectation: "both INSERT 1, or A 40001 and INSERT 1 on retry; rows 0, 1, 2",
        },
        Case {
            name: "pk-distinct-keys-first-commit",
            table: "ins_first",
            ddl: KEYED,
            seed: None,
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && (applied(&o.a) || (failed(&o.a, "40001") && retried(o, Ok(1))))
                    && o.rows == [row(&[1, 1]), row(&[2, 2])]
            },
            expectation: "both INSERT 1, or A 40001 and INSERT 1 on retry; rows 1, 2",
        },
        Case {
            name: "pk-same-key",
            table: "ins_same",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (1, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && (failed(&o.a, "23505")
                        || (failed(&o.a, "40001") && retried(o, Err("23505"))))
                    && o.rows == [row(&[0, 0]), row(&[1, 2])]
            },
            expectation: "A 23505, or A 40001 and 23505 on retry; B's row (1, 2)",
        },
        Case {
            name: "pk-do-nothing-same-key",
            table: "ins_nothing",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1) ON CONFLICT (id) DO NOTHING",
            b: "INSERT INTO {t} VALUES (1, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && (o.a == ok(0) || (failed(&o.a, "40001") && retried(o, Ok(0))))
                    && o.rows == [row(&[0, 0]), row(&[1, 2])]
            },
            expectation: "A INSERT 0, or A 40001 and INSERT 0 on retry; B's row (1, 2)",
        },
        Case {
            name: "pk-insert-under-update",
            table: "ins_update",
            ddl: KEYED,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "UPDATE {t} SET val = 5 WHERE id = 0",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: true,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && (applied(&o.a) || (failed(&o.a, "40001") && retried(o, Ok(1))))
                    && o.rows == [row(&[0, 5]), row(&[1, 1])]
            },
            expectation: "both applied, or A 40001 and INSERT 1 on retry; rows (0, 5), (1, 1)",
        },
        Case {
            name: "pk-other-partition",
            table: "ins_partitions",
            ddl: "(id BIGINT NOT NULL, part BIGINT NOT NULL, val BIGINT, PRIMARY KEY (id)) \
                  PARTITIONED BY (part)",
            seed: Some("INSERT INTO {t} VALUES (0, 1, 0), (0, 2, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2, 2)",
            read: "SELECT id, part, val FROM {t} ORDER BY part, id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            // Each partition has its own version, so nothing is contended.
            allowed: |o| {
                applied(&o.a)
                    && applied(&o.b)
                    && o.rows
                        == [
                            row(&[0, 1, 0]),
                            row(&[1, 1, 1]),
                            row(&[0, 2, 0]),
                            row(&[2, 2, 2]),
                        ]
            },
            expectation: "both INSERT 1: different partitions do not race",
        },
        Case {
            name: "append-same-partition",
            table: "ins_append",
            ddl: APPEND,
            seed: Some("INSERT INTO {t} VALUES (0, 0)"),
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.a)
                    && applied(&o.b)
                    && o.rows == [row(&[0, 0]), row(&[1, 1]), row(&[2, 2])]
            },
            expectation: "both INSERT 1: an append retries its lost version race",
        },
        Case {
            name: "append-first-commit",
            table: "ins_append_first",
            ddl: APPEND,
            seed: None,
            a: "INSERT INTO {t} VALUES (1, 1)",
            b: "INSERT INTO {t} VALUES (2, 2)",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.a) && applied(&o.b) && o.rows == [row(&[1, 1]), row(&[2, 2])]
            },
            expectation: "both INSERT 1: an append retries its lost version race",
        },
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_races() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move { run_cases(h, &cases()).await })
    })
    .await
}

/// The same races with every write planned onto two real Flight workers: the
/// workers write the files and the coordinator publishes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_insert_races() -> Result<()> {
    support::run_exclusive_distributed_insert_suite(|h| {
        Box::pin(async move { run_cases(h, &cases()).await })
    })
    .await
}
