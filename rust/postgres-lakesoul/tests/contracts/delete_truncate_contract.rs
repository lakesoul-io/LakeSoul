// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `DELETE` and `TRUNCATE` contracts against the real server.

use crate::support;

use std::collections::BTreeMap;

use crate::support::Harness;
use anyhow::{Context, Result, ensure};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_and_truncate_contract() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { scenarios(h).await })).await
}

/// A committed text index must keep matching current rows through the
/// non-CDC `DELETE` rewrite path and through `TRUNCATE`, including the stale
/// index left after a truncate and later inserts.
///
/// Text maintenance is deferred: the initial catch-up commits the shards, while
/// DELETE republishes rewritten data files without touching the index and
/// TRUNCATE publishes an empty snapshot without touching it either. Every
/// relevance-ordered query must use the stale index commit plus the pending
/// tail/fallback exactly, never trust stale coverage, and only the deferred
/// worker may publish new index artifacts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_index_delete_and_truncate_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move { text_index_delete_and_truncate(h).await })
    })
    .await
}

/// Deferred text index + pending tail + DELETE/TRUNCATE: the tail rows are
/// unindexed before the DELETE rewrite, and because DELETE/TRUNCATE never
/// rebuild the index, the stale commit and pending tail survive both. Queries
/// must match the current relation at every step and never trust stale
/// coverage until the worker catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_index_pending_tail_delete_truncate_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move { text_index_pending_tail_delete_truncate(h).await })
    })
    .await
}

/// `DELETE ... RETURNING` plans the standard rewrite rather than the keyed
/// path. It must still commit data only: the deferred text worker owns the
/// rebuild, so no index artifacts may change inside the DELETE statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_index_delete_returning_stays_deferred_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move { text_index_delete_returning_stays_deferred(h).await })
    })
    .await
}

async fn text_index_delete_returning_stays_deferred(h: &Harness) -> Result<()> {
    let table = "del_text_returning";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
             WITH (text_index_columns = '[{{\"column\":\"body\"}}]', \
                   index_maintenance = 'deferred')"
        ))
        .await
        .context("CREATE TABLE deferred text fixture for DELETE RETURNING")?;
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 'apple pie'), (2, 'apple juice'), (3, 'banana bread')"
        ))
        .await
        .context("INSERT deferred text fixture for DELETE RETURNING")?;
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must build the deferred text index"
    );
    let index_before = h
        .table_file_bytes(table)
        .await?
        .into_iter()
        .filter(|(path, _)| path.contains("_text_index"))
        .collect::<BTreeMap<_, _>>();
    ensure!(
        !index_before.is_empty(),
        "deferred catch-up must commit text index artifacts"
    );

    let rows = h
        .lake
        .query(
            &format!("DELETE FROM {table} WHERE id = 1 RETURNING id"),
            &[],
        )
        .await
        .context("DELETE ... RETURNING on deferred text table")?;
    ensure!(
        rows.len() == 1 && rows[0].get::<_, i64>(0) == 1,
        "DELETE RETURNING must report the deleted key"
    );
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_before,
        "DELETE RETURNING must not publish text index artifacts before the worker"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![2],
        "pending tail must hide the deleted key and keep key 2"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "pending tail must hide the deleted key's old body"
    );

    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must catch up after DELETE RETURNING"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![2],
        "rebuilt index must match the post-DELETE relation"
    );
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            != index_before,
        "worker catch-up must advance the text index artifacts"
    );
    eprintln!(
        "PASS case=text-index-delete-returning deferred-write=ok pending-tail=ok worker-catchup=ok"
    );
    Ok(())
}

/// Range-partitioned deferred text index + whole-table `DELETE` and
/// `TRUNCATE PARTITION`: both take the partition-clear path, which must leave
/// stale index artifacts untouched and never rebuild inside the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_index_partition_clear_stays_deferred_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move { text_index_partition_clear_stays_deferred(h).await })
    })
    .await
}

async fn text_index_partition_clear_stays_deferred(h: &Harness) -> Result<()> {
    let table = "del_text_part";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (part INT NOT NULL, id BIGINT NOT NULL, body TEXT, \
             PRIMARY KEY (id)) PARTITIONED BY (part) \
             WITH (text_index_columns = '[{{\"column\":\"body\"}}]', \
                   index_maintenance = 'deferred', hash_bucket_num = 1)"
        ))
        .await
        .context("CREATE TABLE partitioned deferred text fixture")?;
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 1, 'apple pie'), (1, 2, 'banana bread'), \
             (2, 3, 'apple tart'), (2, 4, 'cherry cake')"
        ))
        .await
        .context("INSERT partitioned deferred text fixture")?;
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must build the partitioned deferred text index"
    );
    let index_before = h
        .table_file_bytes(table)
        .await?
        .into_iter()
        .filter(|(path, _)| path.contains("_text_index"))
        .collect::<BTreeMap<_, _>>();
    ensure!(
        !index_before.is_empty(),
        "partitioned catch-up must commit text index artifacts"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![1, 3],
        "initial partitioned apple rows"
    );

    // Whole-table DELETE without WHERE is a partition clear: it publishes
    // empty snapshots and must not touch the index inside the statement.
    let deleted = h
        .lake
        .execute(&format!("DELETE FROM {table}"), &[])
        .await
        .context("DELETE all rows from partitioned text table")?;
    ensure!(deleted == 4, "expected DELETE 4, actual {deleted}");
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_before,
        "whole-table DELETE must not publish text index artifacts before the worker"
    );
    ensure!(
        scalar(h, &format!("SELECT count(*) FROM {table}")).await? == 0,
        "whole-table DELETE must publish empty partitions"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == Vec::<i64>::new(),
        "stale partitioned text index after DELETE must not return apple rows"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "stale partitioned text index after DELETE must not return pie rows"
    );

    // Reinsert into both partitions: before catch-up the stale index commit
    // plus the pending tail must answer exactly; after catch-up the new
    // artifacts must replace the stale coverage.
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 5, 'apple crumble'), (2, 6, 'banana split')"
        ))
        .await
        .context("INSERT after partitioned whole-table DELETE")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![5],
        "post-DELETE partitioned insert apple rows must exclude old rows"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![6],
        "post-DELETE partitioned insert banana rows must exclude old rows"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "pre-DELETE terms must stay hidden after reinsert"
    );
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must catch up after partitioned DELETE/reinsert"
    );
    let index_after_delete = h
        .table_file_bytes(table)
        .await?
        .into_iter()
        .filter(|(path, _)| path.contains("_text_index"))
        .collect::<BTreeMap<_, _>>();
    ensure!(
        index_after_delete != index_before,
        "partitioned catch-up must advance the text index artifacts"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![5],
        "rebuilt partitioned index must keep only the new apple row"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![6],
        "rebuilt partitioned index must keep only the new banana row"
    );

    // TRUNCATE PARTITION clears only partition 2. The remaining partition's
    // index commit must stay untouched while queries hide the cleared rows.
    h.lake
        .batch_execute(&format!("TRUNCATE TABLE {table} PARTITION (part = 2)"))
        .await
        .context("TRUNCATE partition of deferred text table")?;
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_after_delete,
        "TRUNCATE PARTITION must not publish text index artifacts before the worker"
    );
    ensure!(
        scalar(h, &format!("SELECT count(*) FROM {table}")).await? == 1,
        "TRUNCATE PARTITION must keep partition 1 only"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![5],
        "surviving partitioned apple row must remain visible"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == Vec::<i64>::new(),
        "cleared partition banana row must be hidden"
    );
    ensure!(
        text_index_ids(h, table, "split").await? == Vec::<i64>::new(),
        "cleared partition split term must be hidden"
    );

    // A worker pass over the cleared partition has no active files to index and
    // must not build a split for it; the surviving partition is already covered.
    let built = h.run_text_index_worker(table).await?;
    ensure!(
        built == 0,
        "worker must not build an index for an all-cleared partition, built {built}"
    );
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_after_delete,
        "worker pass over a cleared partition must leave text index artifacts unchanged"
    );

    // Reinsert into the cleared partition and catch up: old rows must not
    // reappear and the new row must be served by the repaired partition index.
    h.lake
        .batch_execute(&format!("INSERT INTO {table} VALUES (2, 7, 'apple scone')"))
        .await
        .context("INSERT into previously cleared partition")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![5, 7],
        "reinserted partition rows must join current apple matches"
    );
    ensure!(
        text_index_ids(h, table, "tart").await? == Vec::<i64>::new(),
        "pre-truncate partition terms must stay hidden after reinsert"
    );
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must catch up after partition reinsert"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![5, 7],
        "caught-up partition index must keep the reinserted apple row"
    );
    ensure!(
        text_index_ids(h, table, "tart").await? == Vec::<i64>::new(),
        "caught-up partition index must not resurrect cleared rows"
    );
    eprintln!(
        "PASS case=text-index-partition-clear delete-all=ok reinsert=ok \
         truncate-partition=ok cleared-partition-worker=no-op"
    );
    Ok(())
}

async fn text_index_pending_tail_delete_truncate(h: &Harness) -> Result<()> {
    let table = "del_text_deferred";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
             WITH (text_index_columns = '[{{\"column\":\"body\"}}]', \
                   index_maintenance = 'deferred')"
        ))
        .await
        .context("CREATE TABLE deferred text-indexed fixture")?;
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 'apple pie'), (2, 'banana bread'), (3, 'apple juice')"
        ))
        .await
        .context("INSERT deferred text-indexed fixture")?;
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "queue worker must build the deferred text index"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![1, 3],
        "built deferred index apple rows"
    );

    // Pending tail: update key 1 to a non-apple body and add key 4.  Neither
    // row is in the committed index yet; the ordered query reads the prefix
    // plus the exact tail.
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 'elderberry pie'), (4, 'apple crumble') \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"
        ))
        .await
        .context("INSERT pending tail over deferred text index")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![3, 4],
        "pending-tail apple rows must hide key 1 and include key 4"
    );
    ensure!(
        text_index_ids(h, table, "elderberry").await? == vec![1],
        "pending-tail elderberry row"
    );

    // DELETE while the pending tail exists: the rewrite publishes current rows
    // without rebuilding the index, so the stale commit plus the new pending
    // tail must answer exactly.
    let index_before_delete = h
        .table_file_bytes(table)
        .await?
        .into_iter()
        .filter(|(path, _)| path.contains("_text_index"))
        .collect::<BTreeMap<_, _>>();
    let deleted = h
        .lake
        .execute(&format!("DELETE FROM {table} WHERE id = 1"), &[])
        .await
        .context("DELETE with pending text tail")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_before_delete,
        "DELETE must leave the deferred text index artifacts stale until catch-up"
    );
    ensure!(
        text_index_ids(h, table, "elderberry").await? == Vec::<i64>::new(),
        "DELETE must hide the pending-tail elderberry body of key 1"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![3, 4],
        "DELETE must keep untouched key 3 and the pending-tail apple row from key 4"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "DELETE must hide key 1's old pie body"
    );

    // Another pending tail after the DELETE, then TRUNCATE with both a stale
    // index commit and pending rows outstanding.
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (2, 'banana split'), (5, 'apple tart') \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"
        ))
        .await
        .context("INSERT pending tail after text-indexed DELETE")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![3, 4, 5],
        "post-DELETE pending tail apple rows: untouched key 3, key 4, new key 5"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![2],
        "post-DELETE pending tail banana row"
    );
    ensure!(
        text_index_ids(h, table, "split").await? == vec![2],
        "post-DELETE pending tail must replace key 2's old bread body"
    );
    ensure!(
        text_index_ids(h, table, "bread").await? == Vec::<i64>::new(),
        "post-DELETE pending tail must hide key 2's old bread body"
    );

    let files_before_truncate = h.table_file_bytes(table).await?;
    ensure!(
        files_before_truncate
            .keys()
            .any(|path| path.contains("_text_index")),
        "deferred text index artifacts must exist before TRUNCATE"
    );
    h.lake
        .batch_execute(&format!("TRUNCATE TABLE {table}"))
        .await
        .context("TRUNCATE deferred text-indexed table with pending tail")?;
    let files_after_truncate = h.table_file_bytes(table).await?;
    ensure!(
        files_after_truncate
            .keys()
            .any(|path| path.contains("_text_index")),
        "TRUNCATE must leave the stale deferred text index artifacts"
    );
    ensure!(
        scalar(h, &format!("SELECT count(*) FROM {table}")).await? == 0,
        "TRUNCATE must publish an empty relation"
    );
    for term in ["apple", "banana", "split", "tart"] {
        ensure!(
            text_index_ids(h, table, term).await? == Vec::<i64>::new(),
            "stale deferred text index after TRUNCATE must not return '{term}' rows"
        );
    }

    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (6, 'banana bread'), (7, 'elderberry tart')"
        ))
        .await
        .context("INSERT after deferred text-indexed TRUNCATE")?;
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![6],
        "post-TRUNCATE banana rows must exclude pre-truncate rows"
    );
    ensure!(
        text_index_ids(h, table, "elderberry").await? == vec![7],
        "post-TRUNCATE elderberry rows must exclude pre-truncate rows"
    );
    ensure!(
        text_index_ids(h, table, "tart").await? == vec![7],
        "post-TRUNCATE tart row"
    );
    for term in ["apple", "split"] {
        ensure!(
            text_index_ids(h, table, term).await? == Vec::<i64>::new(),
            "pre-truncate term '{term}' must stay hidden after new writes"
        );
    }

    eprintln!(
        "PASS case=text-index-pending-tail-delete-truncate deferred-build=ok \
         pending-tail=ok delete-stale=ok truncate-stale=hidden insert-after-truncate=ok"
    );
    Ok(())
}

async fn text_index_delete_and_truncate(h: &Harness) -> Result<()> {
    let table = "del_text_index";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
             WITH (text_index_columns = '[{{\"column\":\"body\"}}]')"
        ))
        .await
        .context("CREATE TABLE text-indexed delete/truncate fixture")?;
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (1, 'apple pie'), (2, 'banana bread'), \
             (3, 'apple juice'), (4, 'cherry tart')"
        ))
        .await
        .context("INSERT text-indexed delete/truncate fixture")?;
    ensure!(
        h.catch_up_text_index(table).await? > 0,
        "deferred worker must build the initial text index"
    );

    let files_before = h.table_file_bytes(table).await?;
    ensure!(
        files_before.keys().any(|path| path.contains("_text_index")),
        "deferred catch-up must commit text index artifacts: {:?}",
        files_before.keys().collect::<Vec<_>>()
    );
    let index_before = files_before
        .iter()
        .filter(|(path, _)| path.contains("_text_index"))
        .map(|(path, bytes)| (path.clone(), bytes.clone()))
        .collect::<BTreeMap<_, _>>();
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![1, 3],
        "pre-delete apple rows"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![2],
        "pre-delete banana rows"
    );

    let deleted = h
        .lake
        .execute(&format!("DELETE FROM {table} WHERE id = 1"), &[])
        .await
        .context("DELETE from text-indexed table")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        scalar(h, &format!("SELECT count(*) FROM {table}")).await? == 3,
        "DELETE must remove exactly one row"
    );
    ensure!(
        h.table_file_bytes(table)
            .await?
            .into_iter()
            .filter(|(path, _)| path.contains("_text_index"))
            .collect::<BTreeMap<_, _>>()
            == index_before,
        "DELETE must leave the deferred text index artifacts stale until catch-up"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![3],
        "DELETE must hide the deleted row's old apple body"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "DELETE must hide the deleted row's old pie body"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![2],
        "untouched banana row must survive DELETE"
    );

    // A later insert must be visible alongside the DELETE rows without the
    // write path rebuilding the index.
    h.lake
        .batch_execute(&format!("INSERT INTO {table} VALUES (5, 'apple crumble')"))
        .await
        .context("INSERT after text-indexed DELETE")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![3, 5],
        "post-DELETE insert must join current apple rows"
    );
    ensure!(
        text_index_ids(h, table, "crumble").await? == vec![5],
        "post-DELETE insert must be findable by its new term"
    );

    // TRUNCATE publishes an empty snapshot but leaves the previous text index
    // commit in place; queries must return empty, not stale rows or an error.
    let files_before_truncate = h.table_file_bytes(table).await?;
    ensure!(
        files_before_truncate
            .keys()
            .any(|path| path.contains("_text_index")),
        "text index artifacts must exist before TRUNCATE"
    );
    h.lake
        .batch_execute(&format!("TRUNCATE TABLE {table}"))
        .await
        .context("TRUNCATE text-indexed table")?;
    let files_after_truncate = h.table_file_bytes(table).await?;
    ensure!(
        files_after_truncate
            .keys()
            .any(|path| path.contains("_text_index")),
        "TRUNCATE must leave previous text index artifacts as a stale-index fixture"
    );
    ensure!(
        scalar(h, &format!("SELECT count(*) FROM {table}")).await? == 0,
        "TRUNCATE must publish an empty relation"
    );
    ensure!(
        text_index_ids(h, table, "apple").await? == Vec::<i64>::new(),
        "stale text index after TRUNCATE must not return apple rows"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == Vec::<i64>::new(),
        "stale text index after TRUNCATE must not return banana rows"
    );

    // Writing after TRUNCATE must make only the new rows visible; the previous
    // index coverage no longer matches the active files.
    h.lake
        .batch_execute(&format!(
            "INSERT INTO {table} VALUES \
             (6, 'apple tart'), (7, 'banana split')"
        ))
        .await
        .context("INSERT after text-indexed TRUNCATE")?;
    ensure!(
        text_index_ids(h, table, "apple").await? == vec![6],
        "post-TRUNCATE insert apple rows must exclude pre-truncate rows"
    );
    ensure!(
        text_index_ids(h, table, "banana").await? == vec![7],
        "post-TRUNCATE insert banana rows must exclude pre-truncate rows"
    );
    ensure!(
        text_index_ids(h, table, "crumble").await? == Vec::<i64>::new(),
        "pre-truncate terms must stay hidden after new writes"
    );
    ensure!(
        text_index_ids(h, table, "pie").await? == Vec::<i64>::new(),
        "deleted pre-truncate terms must stay hidden"
    );

    eprintln!(
        "PASS case=text-index-delete-truncate delete=ok insert-after-delete=ok \
         truncate=empty stale-after-truncate=hidden insert-after-truncate=ok"
    );
    Ok(())
}

/// Relevance-ordered `text_match` ids over a text-indexed fixture, sorted so
/// assertions compare sets. `ORDER BY text_score(...)` is the shape that routes
/// through the text index, so stale commits and pending tails are exercised
/// rather than bypassed by the exact-scan path used for `ORDER BY id`.
async fn text_index_ids(h: &Harness, table: &str, term: &str) -> Result<Vec<i64>> {
    let sql = format!(
        "SELECT id FROM {table} WHERE text_match(body, '{term}') \
         ORDER BY text_score(body, '{term}') DESC LIMIT 10"
    );
    let mut ids = h
        .lake
        .query(&sql, &[])
        .await
        .with_context(|| format!("query `{sql}`"))?
        .iter()
        .map(|row| row.get::<_, i64>(0))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    Ok(ids)
}

/// CDC tombstones publish with the same strict version check as every other
/// DELETE: concurrent deletes of distinct keys in one partition either succeed
/// or get `40001`, and retrying the conflicted statements converges.
/// (`cdc_rebase_race` proves the same-key interleavings exactly.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_delete_concurrent_commits_conflict_and_retry() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE del_cdc_race (id BIGINT PRIMARY KEY, op TEXT, \
                     val BIGINT) WITH (use_cdc = true, \
                     lakesoul_cdc_change_column = 'op')",
                )
                .await
                .context("CREATE TABLE del_cdc_race")?;
            h.lake
                .batch_execute(
                    "INSERT INTO del_cdc_race \
                     SELECT i AS id, 'insert' AS op, i AS val \
                     FROM generate_series(0, 12) AS t(i)",
                )
                .await
                .context("INSERT del_cdc_race")?;
            let identity = h.table_identity("del_cdc_race").await?;
            let baseline = h.table_baseline(&identity).await?;
            let keys = (1..=12i64).collect::<Vec<_>>();
            let conflicts = h
                .commit_keys_retrying_conflicts(
                    "CDC DELETE",
                    "DELETE FROM del_cdc_race WHERE id = $1",
                    &keys,
                    |id| vec![id],
                )
                .await?;
            ensure!(
                scalar(h, "SELECT count(*) FROM del_cdc_race").await? == 1
                    && scalar(h, "SELECT id FROM del_cdc_race").await? == 0,
                "only the untouched key 0 must remain visible"
            );
            // No conflicted attempt left a file outside a committed commit.
            h.reconcile(&baseline, &[]).await?;
            eprintln!(
                "PASS case=cdc-delete-conflict-retry concurrent=12 conflicts={conflicts}"
            );
            Ok(())
        })
    })
    .await
}

/// The rewrite path with two real Flight workers and local fallback disabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_delete_contract() -> Result<()> {
    support::run_distributed_insert_suite(|h| {
        Box::pin(async move { distributed_delete(h).await })
    })
    .await
}

async fn distributed_delete(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE del_dist (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("CREATE TABLE del_dist")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_dist \
             SELECT i, i * 2 FROM generate_series(1, 1000) AS t(i)",
        )
        .await
        .context("distributed INSERT del_dist")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM del_dist").await? == 1000,
        "distributed insert must write 1000 rows"
    );

    let deleted = h
        .lake
        .execute("DELETE FROM del_dist WHERE id <= 500", &[])
        .await
        .context("distributed DELETE del_dist")?;
    ensure!(deleted == 500, "expected DELETE 500, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_dist").await? == 500,
        "the surviving rows must be 500"
    );
    ensure!(
        scalar(h, "SELECT min(id) FROM del_dist").await? == 501,
        "the first surviving key must be 501"
    );
    eprintln!("PASS case=distributed-delete rewrite=ok rows=500");
    Ok(())
}

async fn scenarios(h: &Harness) -> Result<()> {
    delete_without_primary_key(h).await?;
    delete_parquet(h).await?;
    delete_jsonb(h).await?;
    delete_with_primary_key(h).await?;
    delete_cdc_table(h).await?;
    delete_partition_clear(h).await?;
    delete_null_semantics(h).await?;
    prepared_delete_returning_identity(h).await?;
    append_only_and_lifecycle(h).await?;
    truncate_table(h).await?;
    truncate_partition(h).await?;
    truncate_protocol_paths(h).await?;
    garbage_boundaries(h).await?;
    Ok(())
}

async fn scalar(h: &Harness, sql: &str) -> Result<i64> {
    let row = h
        .lake
        .query_one(sql, &[])
        .await
        .with_context(|| format!("query `{sql}`"))?;
    Ok(row.get(0))
}

async fn delete_without_primary_key(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE del_nopk (id BIGINT, val BIGINT, label TEXT)")
        .await
        .context("CREATE TABLE del_nopk")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_nopk VALUES (1, 10, 'a'), (1, 11, 'b'), (2, 20, 'c'), (3, 30, 'd')",
        )
        .await
        .context("INSERT del_nopk")?;

    let deleted = h
        .lake
        .execute("DELETE FROM del_nopk WHERE id = 1", &[])
        .await
        .context("DELETE del_nopk id=1")?;
    ensure!(deleted == 2, "expected DELETE 2, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_nopk").await? == 2,
        "two rows must remain"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM del_nopk WHERE id = 1").await? == 0,
        "deleted rows must be gone"
    );

    let version: i32 = h
        .reference
        .query_one(
            "SELECT version FROM public.partition_info p \
             JOIN public.table_info t ON t.table_id = p.table_id \
             WHERE t.table_name = 'del_nopk' AND t.table_namespace = $1 \
             ORDER BY p.version DESC LIMIT 1",
            &[&h.lake_namespace],
        )
        .await
        .context("read del_nopk partition version")?
        .get(0);
    ensure!(version >= 1, "DELETE must publish a new partition version");

    let deleted = h
        .lake
        .execute("DELETE FROM del_nopk", &[])
        .await
        .context("DELETE del_nopk all")?;
    ensure!(deleted == 2, "expected DELETE 2, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_nopk").await? == 0,
        "table must be empty"
    );

    h.lake
        .batch_execute("TRUNCATE TABLE del_nopk")
        .await
        .context("TRUNCATE del_nopk")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM del_nopk").await? == 0,
        "truncate must leave the table empty"
    );

    eprintln!("PASS case=delete-nopk rewrite=ok count=2 truncate=ok");
    Ok(())
}

async fn delete_parquet(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE del_parquet (id BIGINT, val BIGINT) \
             WITH (file_format = 'parquet')",
        )
        .await
        .context("CREATE TABLE del_parquet")?;
    h.lake
        .batch_execute("INSERT INTO del_parquet VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .context("INSERT del_parquet")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_parquet WHERE id = 2", &[])
        .await
        .context("DELETE del_parquet")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_parquet").await? == 2,
        "parquet rewrite must keep two rows"
    );
    h.lake
        .batch_execute("DROP TABLE del_parquet")
        .await
        .context("DROP del_parquet")?;
    eprintln!("PASS case=delete-parquet rewrite=ok");
    Ok(())
}

async fn delete_jsonb(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE del_jsonb (id BIGINT PRIMARY KEY, payload JSONB)")
        .await
        .context("CREATE TABLE del_jsonb")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_jsonb VALUES \
             (1, '{\"b\": 2, \"a\": 1}'), (2, '{\"x\": [1, 2]}')",
        )
        .await
        .context("INSERT del_jsonb")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_jsonb WHERE id = 1", &[])
        .await
        .context("DELETE del_jsonb")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");

    let statement = h
        .lake
        .prepare("SELECT payload FROM del_jsonb WHERE id = 2")
        .await
        .context("prepare JSONB SELECT after DELETE")?;
    ensure!(
        statement.columns()[0].type_().oid() == 3802,
        "the rewrite must keep the jsonb result type"
    );
    let row = h
        .lake
        .query_one(&statement, &[])
        .await
        .context("read JSONB after DELETE")?;
    ensure!(
        row.get::<_, serde_json::Value>(0) == serde_json::json!({"x": [1, 2]}),
        "the rewritten JSONB value must survive"
    );

    h.lake
        .batch_execute("DROP TABLE del_jsonb")
        .await
        .context("DROP del_jsonb")?;
    eprintln!("PASS case=delete-jsonb rewrite=ok type=3802");
    Ok(())
}

async fn delete_with_primary_key(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE del_pk (id BIGINT PRIMARY KEY, val BIGINT, label TEXT)",
        )
        .await
        .context("CREATE TABLE del_pk")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_pk VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
        )
        .await
        .context("INSERT del_pk")?;

    let deleted = h
        .lake
        .execute("DELETE FROM del_pk WHERE id = 2", &[])
        .await
        .context("DELETE del_pk id=2")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_pk").await? == 2,
        "two rows must remain"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM del_pk WHERE id = 2").await? == 0,
        "deleted key must be gone"
    );

    let rows = h
        .lake
        .query("DELETE FROM del_pk WHERE id = 3 RETURNING id, val", &[])
        .await
        .context("DELETE ... RETURNING")?;
    ensure!(rows.len() == 1, "RETURNING must return the deleted row");
    ensure!(rows[0].get::<_, i64>(0) == 3, "RETURNING id");
    ensure!(
        rows[0].get::<_, Option<i64>>(1) == Some(30),
        "RETURNING val"
    );

    let statement = h
        .lake
        .prepare("DELETE FROM del_pk WHERE id = $1")
        .await
        .context("prepare DELETE")?;
    let deleted = h
        .lake
        .execute(&statement, &[&1i64])
        .await
        .context("execute prepared DELETE")?;
    ensure!(deleted == 1, "prepared DELETE must delete one row");

    h.lake
        .batch_execute("INSERT INTO del_pk VALUES (4, 40, 'd')")
        .await
        .context("INSERT del_pk before alias DELETE")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_pk AS d WHERE d.id = 4", &[])
        .await
        .context("DELETE with alias")?;
    ensure!(deleted == 1, "alias DELETE must delete one row");

    h.lake
        .batch_execute("INSERT INTO del_pk VALUES (5, 50, 'e'), (6, 60, 'f')")
        .await
        .context("INSERT del_pk before subquery DELETE")?;
    let deleted = h
        .lake
        .execute(
            "DELETE FROM del_pk WHERE id IN (SELECT id FROM del_pk WHERE val = 50)",
            &[],
        )
        .await
        .context("DELETE with a subquery predicate")?;
    ensure!(deleted == 1, "subquery DELETE must delete one row");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_pk").await? == 1,
        "only the unrelated row must remain"
    );

    eprintln!(
        "PASS case=delete-pk rewrite=ok returning=ok prepared=ok alias=ok subquery=ok"
    );
    Ok(())
}

async fn delete_cdc_table(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE del_cdc (id BIGINT PRIMARY KEY, op TEXT, val BIGINT) \
             WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')",
        )
        .await
        .context("CREATE TABLE del_cdc")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_cdc (id, op, val) VALUES \
             (1, 'insert', 10), (2, 'insert', 20), (3, 'insert', 30)",
        )
        .await
        .context("INSERT del_cdc")?;

    let deleted = h
        .lake
        .execute("DELETE FROM del_cdc WHERE id = 2", &[])
        .await
        .context("DELETE del_cdc id=2")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc").await? == 2,
        "the tombstoned key must be hidden"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc WHERE id = 2").await? == 0,
        "the tombstoned key must not be readable"
    );

    h.lake
        .batch_execute(
            "INSERT INTO del_cdc (id, op, val) VALUES (2, 'insert', 21) \
             ON CONFLICT (id) DO UPDATE SET op = EXCLUDED.op, val = EXCLUDED.val",
        )
        .await
        .context("revive del_cdc id=2")?;
    ensure!(
        scalar(h, "SELECT val FROM del_cdc WHERE id = 2").await? == 21,
        "a later insert must revive the key"
    );

    h.lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_cdc WHERE id = 3", &[])
        .await
        .context("DELETE inside a block")?;
    ensure!(deleted == 1, "CDC DELETE in a block must report one row");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc").await? == 2,
        "read-your-writes must hide the staged tombstone"
    );
    h.lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc").await? == 3,
        "rollback must restore the staged tombstone"
    );

    h.lake
        .batch_execute("BEGIN")
        .await
        .context("BEGIN commit")?;
    h.lake
        .execute("DELETE FROM del_cdc WHERE id = 1", &[])
        .await
        .context("DELETE inside a committed block")?;
    h.lake.batch_execute("COMMIT").await.context("COMMIT")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc").await? == 2,
        "COMMIT must publish the staged tombstone"
    );

    h.lake
        .batch_execute(
            "CREATE TABLE del_cdc_nopk (id BIGINT, op TEXT) \
             WITH (use_cdc = true, lakesoul_cdc_change_column = 'op')",
        )
        .await
        .context("CREATE TABLE del_cdc_nopk")?;
    let error = h
        .lake
        .execute("DELETE FROM del_cdc_nopk", &[])
        .await
        .expect_err("CDC DELETE without a primary key must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "CDC DELETE without a primary key must be 0A000, actual {:?}",
        error.code()
    );

    h.lake
        .batch_execute(
            "CREATE TABLE del_cdc_default (id BIGINT PRIMARY KEY, rowkinds TEXT, val BIGINT) \
             WITH (use_cdc = true)",
        )
        .await
        .context("CREATE TABLE del_cdc_default")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_cdc_default (id, rowkinds, val) \
             VALUES (1, 'insert', 10), (2, 'insert', 20)",
        )
        .await
        .context("INSERT del_cdc_default")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_cdc_default WHERE id = 1", &[])
        .await
        .context("DELETE del_cdc_default")?;
    ensure!(
        deleted == 1,
        "default CDC change column must delete one row"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM del_cdc_default").await? == 1,
        "the default CDC tombstone must hide the key"
    );

    h.lake
        .batch_execute("DROP TABLE del_cdc, del_cdc_nopk, del_cdc_default")
        .await
        .context("DROP del_cdc tables")?;
    eprintln!(
        "PASS case=delete-cdc tombstone=ok revive=ok block=ok no-pk=0A000 default=ok"
    );
    Ok(())
}

async fn delete_partition_clear(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE del_range (part INT, id BIGINT, val BIGINT) \
             PARTITIONED BY (part)",
        )
        .await
        .context("CREATE TABLE del_range")?;
    h.lake
        .batch_execute(
            "INSERT INTO del_range VALUES \
             (1, 1, 10), (1, 2, 20), (2, 1, 30), (2, 2, 40)",
        )
        .await
        .context("INSERT del_range")?;

    let deleted = h
        .lake
        .execute("DELETE FROM del_range WHERE part = 1", &[])
        .await
        .context("DELETE del_range part=1")?;
    ensure!(deleted == 2, "expected DELETE 2, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_range").await? == 2,
        "only part=2 must remain"
    );
    let cleared: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.partition_info p \
             JOIN public.table_info t ON t.table_id = p.table_id \
             WHERE t.table_name = 'del_range' AND t.table_namespace = $1 \
               AND p.partition_desc = 'part=1' AND cardinality(p.snapshot) = 0",
            &[&h.lake_namespace],
        )
        .await
        .context("read del_range cleared partition")?
        .get(0);
    ensure!(
        cleared >= 1,
        "partition clear must publish an empty snapshot"
    );

    let deleted = h
        .lake
        .execute("DELETE FROM del_range WHERE val >= 30", &[])
        .await
        .context("DELETE del_range general predicate")?;
    ensure!(deleted == 2, "expected DELETE 2, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_range").await? == 0,
        "general predicate must rewrite both remaining partitions"
    );

    h.lake
        .batch_execute("INSERT INTO del_range VALUES (1, 1, 10), (2, 2, 40), (2, 3, 50)")
        .await
        .context("INSERT del_range before mixed predicate")?;
    let before: i32 = h
        .reference
        .query_one(
            "SELECT version FROM public.partition_info p \
             JOIN public.table_info t ON t.table_id = p.table_id \
             WHERE t.table_name = 'del_range' AND t.table_namespace = $1 \
               AND p.partition_desc = 'part=1' \
             ORDER BY p.version DESC LIMIT 1",
            &[&h.lake_namespace],
        )
        .await
        .context("read del_range part=1 version")?
        .get(0);
    let deleted = h
        .lake
        .execute("DELETE FROM del_range WHERE part = 2 AND val = 40", &[])
        .await
        .context("DELETE mixed partition predicate")?;
    ensure!(deleted == 1, "expected DELETE 1, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_range WHERE part = 1").await? == 1,
        "part=1 must not be rewritten"
    );
    let after: i32 = h
        .reference
        .query_one(
            "SELECT version FROM public.partition_info p \
             JOIN public.table_info t ON t.table_id = p.table_id \
             WHERE t.table_name = 'del_range' AND t.table_namespace = $1 \
               AND p.partition_desc = 'part=1' \
             ORDER BY p.version DESC LIMIT 1",
            &[&h.lake_namespace],
        )
        .await
        .context("read del_range part=1 version after DELETE")?
        .get(0);
    ensure!(
        before == after,
        "a partition-only conjunct must keep other partitions untouched          (before={before}, after={after})"
    );

    h.lake
        .batch_execute("INSERT INTO del_range VALUES (2, 4, 60)")
        .await
        .context("INSERT del_range before IN")?;
    let deleted = h
        .lake
        .execute("DELETE FROM del_range WHERE part IN (1, 2)", &[])
        .await
        .context("DELETE del_range IN")?;
    ensure!(deleted == 3, "expected DELETE 3, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_range").await? == 0,
        "partition IN must clear every selected partition"
    );

    eprintln!("PASS case=delete-partition clear=ok rewrite=ok in=ok");
    Ok(())
}

async fn delete_null_semantics(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE del_null (id BIGINT, val BIGINT)")
        .await
        .context("CREATE TABLE del_null")?;
    h.lake
        .batch_execute("INSERT INTO del_null VALUES (1, NULL), (2, 10), (3, NULL)")
        .await
        .context("INSERT del_null")?;

    let deleted = h
        .lake
        .execute("DELETE FROM del_null WHERE val = NULL", &[])
        .await
        .context("DELETE val = NULL")?;
    ensure!(deleted == 0, "NULL comparison must delete nothing");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_null").await? == 3,
        "all rows must remain"
    );

    let deleted = h
        .lake
        .execute("DELETE FROM del_null WHERE val IS NULL", &[])
        .await
        .context("DELETE val IS NULL")?;
    ensure!(deleted == 2, "expected DELETE 2, actual {deleted}");
    ensure!(
        scalar(h, "SELECT count(*) FROM del_null").await? == 1,
        "only the non-NULL row must remain"
    );

    eprintln!("PASS case=delete-null three-valued=ok");
    Ok(())
}

async fn prepared_delete_returning_identity(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE del_prep (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("CREATE TABLE del_prep")?;
    h.lake
        .batch_execute("INSERT INTO del_prep VALUES (1, 10)")
        .await
        .context("INSERT del_prep")?;
    // Prepared on this connection while the table is still the old one.
    let statement = h
        .lake
        .prepare("DELETE FROM del_prep WHERE id = $1 RETURNING id")
        .await
        .context("prepare DELETE ... RETURNING")?;

    // A different connection drops and recreates the name. This connection's
    // prepared plan keeps the old table_id; PostgreSQL's old relation is gone,
    // so the Execute must not bind the replacement.
    let other = h.connect_lake().await?;
    other
        .batch_execute("DROP TABLE del_prep")
        .await
        .context("cross-connection DROP del_prep")?;
    other
        .batch_execute("CREATE TABLE del_prep (id BIGINT PRIMARY KEY, val BIGINT)")
        .await
        .context("cross-connection re-create del_prep")?;
    other
        .batch_execute("INSERT INTO del_prep VALUES (1, 999)")
        .await
        .context("cross-connection INSERT recreated del_prep")?;

    let error = h
        .lake
        .query(&statement, &[&1i64])
        .await
        .expect_err("a prepared DELETE RETURNING must not write the recreated table");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE),
        "recreated target must be 42P01, actual {:?}",
        error.code()
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM del_prep").await? == 1,
        "the recreated table must keep its row"
    );

    other
        .batch_execute("DROP TABLE del_prep")
        .await
        .context("DROP recreated del_prep")?;
    eprintln!("PASS case=delete-prepared-returning identity=42P01 row-kept");
    Ok(())
}

async fn append_only_and_lifecycle(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE del_append (id BIGINT, val BIGINT) \
             WITH (append_only = true)",
        )
        .await
        .context("CREATE TABLE del_append")?;
    h.lake
        .batch_execute("INSERT INTO del_append VALUES (1, 10), (2, 20)")
        .await
        .context("INSERT del_append")?;

    let error = h
        .lake
        .execute("DELETE FROM del_append WHERE id = 1", &[])
        .await
        .expect_err("DELETE on appendOnly must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "appendOnly DELETE must be 0A000, actual {:?}",
        error.code()
    );

    h.lake
        .batch_execute("TRUNCATE TABLE del_append")
        .await
        .context("TRUNCATE appendOnly")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM del_append").await? == 0,
        "TRUNCATE must reset an appendOnly table"
    );
    h.lake
        .batch_execute("INSERT INTO del_append VALUES (3, 30)")
        .await
        .context("INSERT after appendOnly TRUNCATE")?;

    h.lake
        .batch_execute("TRUNCATE TABLE IF EXISTS missing_truncate")
        .await
        .context("TRUNCATE IF EXISTS")?;
    let error = h
        .lake
        .batch_execute("TRUNCATE TABLE missing_truncate")
        .await
        .expect_err("TRUNCATE missing table must fail");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE),
        "missing table must be 42P01, actual {:?}",
        error.code()
    );

    eprintln!("PASS case=delete-append-only=0A000 truncate=ok if-exists=ok");
    Ok(())
}

async fn truncate_table(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE trunc_a (id BIGINT, val BIGINT)")
        .await
        .context("CREATE TABLE trunc_a")?;
    h.lake
        .batch_execute("CREATE TABLE trunc_b (id BIGINT, val BIGINT)")
        .await
        .context("CREATE TABLE trunc_b")?;
    h.lake
        .batch_execute("INSERT INTO trunc_a VALUES (1, 10), (2, 20)")
        .await
        .context("INSERT trunc_a")?;
    h.lake
        .batch_execute("INSERT INTO trunc_b VALUES (1, 10)")
        .await
        .context("INSERT trunc_b")?;

    h.lake
        .batch_execute("TRUNCATE TABLE trunc_a, trunc_b")
        .await
        .context("TRUNCATE two tables")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_a").await? == 0,
        "trunc_a must be empty"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_b").await? == 0,
        "trunc_b must be empty"
    );

    let empty_snapshots: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.partition_info p \
             JOIN public.table_info t ON t.table_id = p.table_id \
             WHERE t.table_name = 'trunc_a' AND t.table_namespace = $1 \
               AND cardinality(p.snapshot) = 0",
            &[&h.lake_namespace],
        )
        .await
        .context("read trunc_a empty snapshots")?
        .get(0);
    ensure!(
        empty_snapshots >= 1,
        "TRUNCATE must publish an empty snapshot"
    );

    h.lake
        .batch_execute("INSERT INTO trunc_a VALUES (3, 30)")
        .await
        .context("INSERT after TRUNCATE")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_a").await? == 1,
        "writes after TRUNCATE must work"
    );

    eprintln!("PASS case=truncate table=ok multi-table=ok empty-snapshot=ok");
    Ok(())
}

async fn truncate_partition(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute(
            "CREATE TABLE trunc_part (part INT, id BIGINT, val BIGINT) \
             PARTITIONED BY (part)",
        )
        .await
        .context("CREATE TABLE trunc_part")?;
    h.lake
        .batch_execute("INSERT INTO trunc_part VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30)")
        .await
        .context("INSERT trunc_part")?;

    h.lake
        .batch_execute("TRUNCATE TABLE trunc_part PARTITION (part = 1)")
        .await
        .context("TRUNCATE PARTITION")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_part").await? == 1,
        "only part=1 must be cleared"
    );
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_part WHERE part = 2").await? == 1,
        "part=2 must remain"
    );

    h.lake
        .batch_execute(
            "CREATE TABLE trunc_multi (p1 INT, p2 INT, id BIGINT) \
             PARTITIONED BY (p1, p2)",
        )
        .await
        .context("CREATE TABLE trunc_multi")?;
    h.lake
        .batch_execute(
            "INSERT INTO trunc_multi VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30)",
        )
        .await
        .context("INSERT trunc_multi")?;
    h.lake
        .batch_execute("TRUNCATE TABLE trunc_multi PARTITION (p1 = 1, p2 = 2)")
        .await
        .context("TRUNCATE multi-column partition")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_multi").await? == 2,
        "only (1,2) must be cleared"
    );
    ensure!(
        scalar(
            h,
            "SELECT count(*) FROM trunc_multi WHERE p1 = 1 AND p2 = 1"
        )
        .await?
            == 1,
        "(1,1) must remain"
    );

    eprintln!("PASS case=truncate-partition partition=1 remaining=1 multi-column=ok");
    Ok(())
}

async fn truncate_protocol_paths(h: &Harness) -> Result<()> {
    h.lake
        .batch_execute("CREATE TABLE trunc_proto (id BIGINT, val BIGINT)")
        .await
        .context("CREATE TABLE trunc_proto")?;
    h.lake
        .batch_execute("INSERT INTO trunc_proto VALUES (1, 10)")
        .await
        .context("INSERT trunc_proto")?;

    let statement = h
        .lake
        .prepare("TRUNCATE TABLE trunc_proto")
        .await
        .context("prepare TRUNCATE")?;
    h.lake
        .execute(&statement, &[])
        .await
        .context("execute prepared TRUNCATE")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_proto").await? == 0,
        "prepared TRUNCATE must clear the table"
    );

    h.lake
        .batch_execute("INSERT INTO trunc_proto VALUES (2, 20)")
        .await
        .context("INSERT before DELETE batch")?;
    let error = h
        .lake
        .simple_query("SELECT 1; DELETE FROM trunc_proto")
        .await
        .expect_err("DELETE in a simple-query batch must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "DELETE in a batch must be 0A000, actual {:?}",
        error.code()
    );

    let error = h
        .lake
        .simple_query("SELECT 1; TRUNCATE TABLE trunc_proto")
        .await
        .expect_err("TRUNCATE in a simple-query batch must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "TRUNCATE in a batch must be 0A000, actual {:?}",
        error.code()
    );

    h.lake
        .batch_execute("TRUNCATE TABLE trunc_proto RESTART IDENTITY CASCADE")
        .await
        .context("TRUNCATE CASCADE RESTART IDENTITY")?;
    ensure!(
        scalar(h, "SELECT count(*) FROM trunc_proto").await? == 0,
        "TRUNCATE options must not stop the table reset"
    );

    eprintln!("PASS case=truncate-protocol prepared=ok batch=0A000 options=ok");
    Ok(())
}

async fn garbage_boundaries(h: &Harness) -> Result<()> {
    let error = h
        .lake
        .execute("DELETE FROM missing_table", &[])
        .await
        .expect_err("DELETE on a missing table must fail");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE),
        "missing table must be 42P01, actual {:?}",
        error.code()
    );

    let error = h
        .lake
        .execute(
            "DELETE FROM del_pk USING del_pk AS other WHERE del_pk.id = other.id",
            &[],
        )
        .await
        .expect_err("DELETE ... USING must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "DELETE ... USING must be 0A000, actual {:?}",
        error.code()
    );

    h.lake.batch_execute("BEGIN").await.context("BEGIN")?;
    let error = h
        .lake
        .execute("DELETE FROM del_nopk WHERE id = 1", &[])
        .await
        .expect_err("rewrite DELETE in a block must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "rewrite DELETE in a block must be 0A000, actual {:?}",
        error.code()
    );
    h.lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    h.lake
        .batch_execute("BEGIN")
        .await
        .context("BEGIN for TRUNCATE")?;
    let error = h
        .lake
        .batch_execute("TRUNCATE TABLE del_pk")
        .await
        .expect_err("TRUNCATE in a block must be refused");
    ensure!(
        error.code() == Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED),
        "TRUNCATE in a block must be 0A000, actual {:?}",
        error.code()
    );
    h.lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;

    eprintln!(
        "PASS case=delete-truncate-boundaries missing=42P01 using=0A000 block=0A000"
    );
    Ok(())
}
