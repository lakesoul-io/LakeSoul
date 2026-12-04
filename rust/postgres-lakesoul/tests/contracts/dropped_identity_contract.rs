// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The old-ID checks find a dropped table's rows by the identity captured
//! before the DROP.
//!
//! Each case leaves one row that the DROP cascade should have removed and
//! proves the check reports it. A count through the live `table_info` row,
//! as the helpers these checks replaced did for partition and commit rows,
//! finds nothing once that row is gone; those helpers did not look at index
//! shards at all.

use anyhow::{Context, Result, bail, ensure};
use lakesoul_metadata::index_catalog::normalize_index_prefix;

use crate::support::{self, Harness, IdentityRows, TableIdentity};

/// A partition row the cascade should have removed.
const LEFTOVER_PARTITION: &str = "INSERT INTO public.partition_info \
     (table_id, partition_desc, version, commit_op, snapshot) \
     VALUES ($1, '-5', 0, 'AppendCommit', '{}')";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_identity_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            leftover_partition_row(h).await?;
            shards_across_a_same_path_recreate(h).await
        })
    })
    .await
}

/// `assert_dropped` must reject `identity` and name `rows` in its error.
async fn ensure_reported(
    h: &Harness,
    identity: &TableIdentity,
    rows: &str,
) -> Result<()> {
    match h.assert_dropped(identity).await {
        Ok(()) => bail!(
            "assert_dropped accepted {} with a leftover row ({rows})",
            identity.table_id
        ),
        Err(error) => {
            let error = format!("{error:#}");
            ensure!(error.contains(rows), "expected `{rows}` in: {error}");
            Ok(())
        }
    }
}

async fn insert_shard(h: &Harness, prefix: &str) -> Result<i64> {
    Ok(h.reference
        .query_one(
            "INSERT INTO public.index_shard (kind, index_prefix) \
             VALUES ('vector', $1) RETURNING shard_id",
            &[&prefix],
        )
        .await
        .with_context(|| format!("insert index shard {prefix}"))?
        .get(0))
}

async fn delete_shard(h: &Harness, shard_id: i64) -> Result<()> {
    h.reference
        .execute(
            "DELETE FROM public.index_shard WHERE shard_id = $1",
            &[&shard_id],
        )
        .await
        .with_context(|| format!("delete index shard {shard_id}"))?;
    Ok(())
}

async fn leftover_partition_row(h: &Harness) -> Result<()> {
    const TABLE: &str = "old_id_rows";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {TABLE} (id BIGINT PRIMARY KEY, val BIGINT)"
        ))
        .await?;
    h.lake
        .batch_execute(&format!("INSERT INTO {TABLE} VALUES (1, 1)"))
        .await?;
    let identity = h.table_identity(TABLE).await?;
    let rows = h.identity_rows(&identity).await?;
    ensure!(
        rows.table_info == 1 && rows.partition_info > 0 && rows.data_commit_info > 0,
        "the table must own partition and commit rows before the DROP: {rows}"
    );
    h.lake.batch_execute(&format!("DROP TABLE {TABLE}")).await?;
    h.assert_dropped(&identity)
        .await
        .context("the DROP cascades")?;

    h.connect_metadata()
        .await?
        .execute(LEFTOVER_PARTITION, &[&identity.table_id])
        .await
        .context("leave a partition row under the dropped id")?;
    let through_live: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.partition_info WHERE table_id IN \
             (SELECT table_id FROM public.table_info \
              WHERE table_namespace = $1 AND table_name = $2)",
            &[&h.lake_namespace, &TABLE],
        )
        .await?
        .get(0);
    let reported = ensure_reported(h, &identity, "partition_info=1").await;
    h.reference
        .execute(
            "DELETE FROM public.partition_info WHERE table_id = $1",
            &[&identity.table_id],
        )
        .await?;
    ensure!(
        through_live == 0,
        "a count through the live table_info row must miss the leftover, found {through_live}"
    );
    reported?;
    h.assert_dropped(&identity).await?;
    eprintln!("PASS case=old-id-partition-row");
    Ok(())
}

/// Shards count by captured id, and by path prefix while no other table has
/// the path: a replacement's shard is not the old table's residue, and a
/// shard captured with the old table stays its own after the path is reused.
async fn shards_across_a_same_path_recreate(h: &Harness) -> Result<()> {
    const TABLE: &str = "old_id_shards";
    h.lake
        .batch_execute(&format!("CREATE TABLE {TABLE} (id INT)"))
        .await?;
    let base = normalize_index_prefix(&h.table_identity(TABLE).await?.table_path);
    let captured_prefix = format!("{base}/_vector_index/captured");
    let captured = insert_shard(h, &captured_prefix).await?;
    let old = h.table_identity(TABLE).await?;
    ensure!(
        old.shard_ids == [captured],
        "the identity must capture the table's shard: {:?}",
        old.shard_ids
    );
    let rows = h.identity_rows(&old).await?;
    ensure!(
        rows == IdentityRows {
            index_shard: 1,
            ..IdentityRows::REGISTERED
        },
        "a live table owns its shard: {rows}"
    );
    h.lake.batch_execute(&format!("DROP TABLE {TABLE}")).await?;
    h.assert_dropped(&old)
        .await
        .context("the DROP removes the table's shard")?;

    // Under the path while no table has it: the dropped table's.
    let stray = insert_shard(h, &format!("{base}/_vector_index/stray")).await?;
    let reported = ensure_reported(h, &old, "index_shard=1").await;
    delete_shard(h, stray).await?;
    reported.context("a shard left under the dropped table's path")?;

    // Under the path of a same-path replacement: the replacement's.
    h.lake
        .batch_execute(&format!("CREATE TABLE {TABLE} (id INT)"))
        .await?;
    let new = h.table_identity(TABLE).await?;
    ensure!(
        new.table_id != old.table_id && new.table_path == old.table_path,
        "the replacement must reuse the path under a new id: old {old:?}, new {new:?}"
    );
    insert_shard(h, &format!("{base}/_vector_index/replacement")).await?;
    h.assert_dropped(&old)
        .await
        .context("a replacement's shard is not the old table's residue")?;
    let rows = h.identity_rows(&new).await?;
    ensure!(
        rows.index_shard == 1,
        "the replacement owns the shard under its path: {rows}"
    );

    // Captured with the old table: still its own once the path is reused.
    h.reference
        .execute(
            "INSERT INTO public.index_shard (shard_id, kind, index_prefix) \
             VALUES ($1, 'vector', $2)",
            &[&captured, &captured_prefix],
        )
        .await
        .context("restore the old table's shard")?;
    let reported = ensure_reported(h, &old, "index_shard=1").await;
    delete_shard(h, captured).await?;
    reported.context("a shard captured with the old table, under a reused path")?;

    h.lake.batch_execute(&format!("DROP TABLE {TABLE}")).await?;
    h.assert_dropped(&new)
        .await
        .context("the replacement's DROP removes its shard")?;
    h.assert_dropped(&old).await?;
    eprintln!("PASS case=old-id-index-shards");
    Ok(())
}
