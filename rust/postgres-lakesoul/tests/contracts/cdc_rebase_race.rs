// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Same-key races between two writers on one partition.
//!
//! Writer A runs on the harness coordinator and is held before its first
//! `partition_info` insert: its snapshot is captured and its files are
//! written, but it has not claimed a partition version. Writer B then runs a
//! statement on the same key and commits, once through an independent peer
//! coordinator and once through another connection of A's coordinator
//! ([`crate::write_race`]). A is released afterwards. Each case lists the
//! outcomes PostgreSQL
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

use anyhow::Result;

use crate::support;
use crate::write_race::{Case, Hold, applied, failed, ok, row, run_cases};

const CDC_VAL: &str = "(id BIGINT PRIMARY KEY, op TEXT, val BIGINT) \
     WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')";

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "control-plain-increment",
            table: "race_plain_inc",
            ddl: "(id BIGINT PRIMARY KEY, val BIGINT)",
            seed: Some("INSERT INTO {t} VALUES (1, 0)"),
            a: "UPDATE {t} SET val = val + 1 WHERE id = 1",
            b: "UPDATE {t} SET val = val + 1 WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (1, 0, 0)"),
            a: "INSERT INTO {t} (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO {t} (id, b) VALUES (1, 2) \
                ON CONFLICT (id) DO UPDATE SET b = EXCLUDED.b",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: true,
            // The sparse upsert reads no old value, so it rebases: both
            // writes land, and `40001` would mean it no longer does.
            allowed: |o| applied(&o.b) && applied(&o.a) && o.rows == [row(&[1, 1, 2])],
            expectation: "both INSERT 0 1 with (1,2)",
        },
        Case {
            name: "control-sparse-upsert-fresh-key",
            table: "race_sparse_fresh",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: Some("INSERT INTO {t} VALUES (2, 0, 0)"),
            a: "INSERT INTO {t} (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO {t} VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (2, 0, 0)"),
            a: "INSERT INTO {t} (id, a) VALUES (1, 1) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a RETURNING id, a, b",
            b: "INSERT INTO {t} VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (1, 0, 0)"),
            a: "INSERT INTO {t} (id, a, b) VALUES (1, 1, 9) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "UPDATE {t} SET b = 2 WHERE id = 1",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b) && failed(&o.a, "40001") && o.rows == [row(&[1, 0, 2])]
            },
            expectation: "A 40001; B's (1,0,2) remains",
        },
        Case {
            name: "sparse-upsert-fresh-key-listed-column",
            table: "race_sparse_listed_fresh",
            ddl: "(id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
            seed: Some("INSERT INTO {t} VALUES (2, 0, 0)"),
            a: "INSERT INTO {t} (id, a, b) VALUES (1, 1, 9) \
                ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a",
            b: "INSERT INTO {t} VALUES (1, 5, 7)",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            allowed: |o| {
                applied(&o.b)
                    && failed(&o.a, "40001")
                    && o.rows == [row(&[1, 5, 7]), row(&[2, 0, 0])]
            },
            expectation: "A 40001; B's (1,5,7) remains",
        },
        Case {
            name: "control-plain-delete-stale-where",
            table: "race_plain_stale_del",
            ddl: "(id BIGINT PRIMARY KEY, val BIGINT)",
            // Row 2 survives, so A's rewrite writes a file it must account for.
            seed: Some("INSERT INTO {t} VALUES (1, 0), (2, 5)"),
            a: "DELETE FROM {t} WHERE val = 0",
            b: "UPDATE {t} SET val = 1 WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
            // A plain-table keyed DELETE held at its partition insert: a loss
            // is the next-version unique-key branch, as for INSERT and UPDATE.
            allowed: |o| {
                applied(&o.b)
                    && (failed(&o.a, "40001") || o.a == ok(0))
                    && o.rows == [row(&[1, 1]), row(&[2, 5])]
            },
            expectation: "A 40001 or DELETE 0; the updated row (1,1) survives",
        },
        Case {
            name: "cdc-increment",
            table: "race_cdc_inc",
            ddl: CDC_VAL,
            seed: Some("INSERT INTO {t} VALUES (1, 'insert', 0)"),
            a: "UPDATE {t} SET val = val + 1 WHERE id = 1",
            b: "UPDATE {t} SET val = val + 1 WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (1, 'insert', 0, 0)"),
            a: "UPDATE {t} SET a = 1 WHERE id = 1",
            b: "UPDATE {t} SET b = 2 WHERE id = 1",
            read: "SELECT id, a, b FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (1, 'insert', 0)"),
            a: "UPDATE {t} SET val = 5 WHERE id = 1",
            b: "DELETE FROM {t} WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
            seed: Some("INSERT INTO {t} VALUES (1, 'insert', 0)"),
            a: "DELETE FROM {t} WHERE val = 0",
            b: "UPDATE {t} SET val = 1 WHERE id = 1",
            read: "SELECT id, val FROM {t} ORDER BY id",
            hold: Hold::PartitionInsert,
            retry: false,
            serializes_locally: false,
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
    support::run_exclusive_suite(|h| {
        Box::pin(async move { run_cases(h, &cases()).await })
    })
    .await
}
