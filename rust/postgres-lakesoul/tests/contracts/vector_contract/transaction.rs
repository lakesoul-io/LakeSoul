// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Read-your-writes and index maintenance for writes published by a
//! transaction block.
//!
//! A transaction stages files, then `COMMIT` publishes the data for deferred
//! vector maintenance. An explicit maintenance pass publishes the new vector
//! index. Text indexes are also deferred: `COMMIT` publishes data only and the
//! text maintenance worker catches the published files up afterwards.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::support::vector::{ANN_TABLE, TEXT_TABLE, corpus_vector};
use crate::support::{Harness, compare};
use lakesoul_common::IndexKind;

pub async fn run(h: &Harness) -> Result<()> {
    run_deferred_index_after_commit(h).await?;
    run_two_statement_text_index(h).await?;
    run_indexed_read_sees_staged(h).await?;
    run_index_only_mode_keeps_ordering(h).await?;
    run_text_score_in_block(h).await
}

/// Verify data publication, deferred vector maintenance, and rollback.
async fn run_deferred_index_after_commit(h: &Harness) -> Result<()> {
    let table = ANN_TABLE;
    let index_dir = h
        .warehouse_dir
        .join(&h.lake_namespace)
        .join(table)
        .join(lakesoul_common::IndexKind::Vector.directory());
    let lake = h.connect_lake().await?;

    let before = index_files(&index_dir)?;
    assert!(
        !before.is_empty(),
        "{table}: fixture maintenance must have published an index"
    );

    // One statement: a single partition, and the block may write it once (the
    // read-your-writes overlay makes several statements safe too, see below).
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(&insert_sql(table, 900), &[])
        .await
        .context("stage a row into an indexed table")?;
    assert_eq!(
        index_files(&index_dir)?,
        before,
        "{table}: a staged write builds no index before COMMIT"
    );
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    assert_eq!(
        index_files(&index_dir)?,
        before,
        "{table}: COMMIT leaves vector publication to deferred maintenance"
    );
    let published: i64 = h
        .lake
        .query_one(
            &format!("SELECT count(*) FROM public.{table} WHERE id = 900"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(published, 1, "{table}: COMMIT publishes the data row");
    assert_eq!(knn_nearest(&lake, table, 900).await?, 900);

    assert_eq!(h.catch_up_vector_index(table).await?, 1);
    let after_maintenance = index_files(&index_dir)?;
    assert_ne!(
        after_maintenance, before,
        "{table}: maintenance must index the files COMMIT published"
    );
    assert_eq!(knn_nearest(&lake, table, 900).await?, 900);

    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(&insert_sql(table, 901), &[])
        .await
        .context("stage one more row")?;
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    assert_eq!(
        index_files(&index_dir)?,
        after_maintenance,
        "{table}: ROLLBACK leaves the index unchanged"
    );
    let rolled_back: i64 = h
        .lake
        .query_one(
            &format!("SELECT count(*) FROM public.{table} WHERE id = 901"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(
        rolled_back, 0,
        "{table}: ROLLBACK leaves the row unpublished"
    );
    eprintln!(
        "sql-compat case=deferred-index-after-commit table={table} \
         files_before={} files_after={} outcome=maintained-post-commit",
        before.len(),
        after_maintenance.len()
    );
    Ok(())
}

/// Two statements of one block may write one partition; `COMMIT` publishes
/// data only, so the deferred text worker must build the index over every file
/// they published, not just the last statement's. The stale index plus pending
/// tail must answer correctly before that catch-up, and the relevance route
/// must serve both rows afterwards.
async fn run_two_statement_text_index(h: &Harness) -> Result<()> {
    let table = TEXT_TABLE;
    let index_dir = h
        .warehouse_dir
        .join(&h.lake_namespace)
        .join(table)
        .join(IndexKind::Text.directory());
    let before = index_files(&index_dir)?;
    assert!(
        !before.is_empty(),
        "{table}: fixture maintenance must have published a text index"
    );
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        &format!("INSERT INTO public.{table} (id, body) VALUES (5, 'kiwi jam')"),
        &[],
    )
    .await
    .context("the first statement stages")?;
    lake.execute(
        &format!("INSERT INTO public.{table} (id, body) VALUES (6, 'kiwi cake')"),
        &[],
    )
    .await
    .context("the second statement stages into the same partition")?;
    lake.batch_execute("COMMIT").await.context("COMMIT")?;
    assert_eq!(
        index_files(&index_dir)?,
        before,
        "{table}: COMMIT leaves text publication to deferred maintenance"
    );

    // The pending tail already answers the deterministic ordered query.
    let rows = lake
        .query(
            &format!(
                "SELECT id FROM public.{table} WHERE text_match(body, 'kiwi') \
                 ORDER BY id LIMIT 10"
            ),
            &[],
        )
        .await
        .context("text search after COMMIT")?;
    let ids = rows
        .iter()
        .map(|row| row.get::<_, i64>(0))
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec![5, 6],
        "COMMIT publishes both statements' rows for the pending tail"
    );

    let built = h.catch_up_text_index(table).await?;
    assert!(
        built > 0,
        "{table}: deferred maintenance must catch up BOTH statements' files, built {built}"
    );
    let after = index_files(&index_dir)?;
    assert_ne!(
        after, before,
        "{table}: maintenance must index the files COMMIT published"
    );

    let score_sql = format!(
        "SELECT id FROM public.{table} WHERE text_match(body, 'kiwi') \
         ORDER BY text_score(body, 'kiwi') DESC LIMIT 10"
    );
    let rows = lake
        .query(&score_sql, &[])
        .await
        .context("relevance text search after catch-up")?;
    let mut ids = rows
        .iter()
        .map(|row| row.get::<_, i64>(0))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![5, 6],
        "the caught-up index covers both statements' files"
    );
    let explanation = compare::simple(&lake, &format!("EXPLAIN VERBOSE {score_sql}"))
        .await
        .context("EXPLAIN relevance text search after catch-up")?;
    let plan = explanation
        .rows
        .iter()
        .filter(|row| row.first().and_then(Option::as_deref) == Some("physical_plan"))
        .filter_map(|row| row.get(1).and_then(Option::as_deref))
        .collect::<Vec<_>>();
    assert_eq!(plan.len(), 1, "expected one physical plan, got {plan:?}");
    assert!(
        plan[0].contains("LakeSoulTextSearchExec"),
        "relevance query must use the text index route: {plan:?}"
    );
    eprintln!(
        "sql-compat case=two-statement-text-index table={table} ids={ids:?} \
         outcome=deferred-catch-up-covers-both"
    );
    Ok(())
}

/// A kNN query inside a block must see the block's staged row: the index
/// shards describe published files only, so the plan falls back to the exact
/// scan, which includes them.
async fn run_indexed_read_sees_staged(h: &Harness) -> Result<()> {
    let table = ANN_TABLE;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(&insert_sql(table, 902), &[])
        .await
        .context("stage a row into the indexed table")?;
    let nearest = knn_nearest(&lake, table, 902).await?;
    assert_eq!(
        nearest, 902,
        "the search sees the row the block just staged"
    );
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    let after: i64 = h
        .lake
        .query_one(
            &format!("SELECT count(*) FROM public.{table} WHERE id = 902"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(after, 0, "the rolled-back row is not published");
    eprintln!(
        "sql-compat case=indexed-read-sees-staged table={table} nearest={nearest} \
         outcome=exact-scan"
    );
    Ok(())
}

/// Index-only mode drops the distance sort in favour of the index's ordering;
/// in a block the rewrite must stay off, so the exact scan still returns the
/// staged row as the nearest one.
async fn run_index_only_mode_keeps_ordering(h: &Harness) -> Result<()> {
    let table = ANN_TABLE;
    let lake = h.connect_lake().await?;
    lake.batch_execute("SET lakesoul_vector_search.rerank = 'index'")
        .await
        .context("index-only rerank mode")?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(&insert_sql(table, 903), &[])
        .await
        .context("stage a row into the indexed table")?;
    let nearest = knn_nearest(&lake, table, 903).await?;
    assert_eq!(
        nearest, 903,
        "index-only mode still orders by distance over the staged rows"
    );
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    lake.batch_execute("SET lakesoul_vector_search.rerank = 'exact'")
        .await
        .context("restore exact rerank mode")?;
    eprintln!(
        "sql-compat case=index-only-keeps-ordering table={table} nearest={nearest} \
         outcome=exact-scan-ordered"
    );
    Ok(())
}

/// `text_match` and the projected `text_score` inside a block are served by
/// the exact scan (the index rewrite is off): both staged rows come back.
async fn run_text_score_in_block(h: &Harness) -> Result<()> {
    let table = TEXT_TABLE;
    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        &format!("INSERT INTO public.{table} (id, body) VALUES (7, 'kiwi jam')"),
        &[],
    )
    .await
    .context("the first statement stages")?;
    lake.execute(
        &format!("INSERT INTO public.{table} (id, body) VALUES (8, 'kiwi cake')"),
        &[],
    )
    .await
    .context("the second statement stages")?;
    // The filter alone is served by the exact scan and sees both rows.
    let rows = lake
        .query(
            &format!(
                "SELECT id FROM public.{table} WHERE text_match(body, 'kiwi') \
                 ORDER BY id LIMIT 10"
            ),
            &[],
        )
        .await
        .context("text_match inside the block")?;
    let mut ids = rows
        .iter()
        .map(|row| row.get::<_, i64>(0))
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![5, 6, 7, 8],
        "the earlier committed rows and both staged rows match"
    );
    // The score is only produced by the index node, which the block's own
    // writes keep off the plan: the projection is refused rather than answered
    // from a stale index.
    let error = lake
        .query(
            &format!(
                "SELECT id FROM public.{table} WHERE text_match(body, 'kiwi') \
                 ORDER BY text_score(body, 'kiwi') DESC LIMIT 10"
            ),
            &[],
        )
        .await
        .err()
        .context("text_score is not served without the index node")?;
    let detail = format!("{error:?}");
    assert!(
        detail.contains("text_score"),
        "the refusal names the function: {detail}"
    );
    lake.batch_execute("ROLLBACK").await.context("ROLLBACK")?;
    let published: i64 = h
        .lake
        .query_one(
            &format!("SELECT count(*) FROM public.{table} WHERE id IN (7, 8)"),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(published, 0, "the rolled-back rows are not published");
    eprintln!(
        "sql-compat case=text-score-in-block table={table} ids={ids:?} \
         outcome=exact-scan"
    );
    Ok(())
}

/// The nearest row to `id`'s own corpus vector, queried inside a block.
async fn knn_nearest(
    lake: &tokio_postgres::Client,
    table: &str,
    id: usize,
) -> Result<i64> {
    let query = corpus_vector(id)
        .iter()
        .map(|component| component.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let rows = lake
        .query(
            &format!(
                "SELECT id FROM public.{table} \
                 ORDER BY vec <-> '[{query}]'::vector(8) LIMIT 1"
            ),
            &[],
        )
        .await
        .with_context(|| format!("kNN search for corpus row {id}"))?;
    rows.first()
        .map(|row| row.get::<_, i64>(0))
        .context("the kNN search returned no row")
}

/// One corpus row with the fixture's own vector, so the index builder sees the
/// same shape it was declared for.
fn insert_sql(table: &str, id: usize) -> String {
    let components = corpus_vector(id)
        .iter()
        .map(|component| component.to_string())
        .collect::<Vec<_>>();
    format!(
        "INSERT INTO public.{table} (id, vec) VALUES ({id}, CAST(ARRAY[{}] AS FLOAT[]))",
        components.join(", ")
    )
}

/// Every file under `directory`, sorted, so two listings compare.
fn index_files(directory: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut pending = vec![directory.to_path_buf()];
    while let Some(next) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&next) else {
            continue;
        };
        for entry in entries {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files.sort();
    Ok(files)
}
