// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Outcome classification of an explicit block's `COMMIT`.
//!
//! A block publishes every table it wrote in one metadata transaction, and the
//! metadata `COMMIT` is the one step whose failure can leave the outcome open.
//! A definite abort there answers its SQLSTATE, publishes no table and deletes
//! the block's files; a lost reply answers `40003`, keeps the files, and the
//! block is published exactly once. Each block writes a primary-key table
//! (compared partition versions) and an append-only table (not compared), so
//! both publication branches and their atomicity across tables are covered.
//! A block with DDL that answers `40003` also reloads the coordinator's
//! catalog first, so the check the error asks for sees the metadata as it is.

use anyhow::{Context, Result, ensure};
use lakesoul_metadata::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
use tokio_postgres::{Client, Config};

use crate::metadata_faults::{METADATA_FAULTS, MetadataProxy};
use crate::support::{self, Harness, Outcome, TableIdentity, Writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_outcome_contract() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            deadlock_at_commit_is_a_definite_abort(h).await?;
            lost_commit_reply_is_an_unknown_outcome(h).await?;
            lost_commit_reply_reloads_the_catalog(h).await
        })
    })
    .await
}

/// A `COMMIT` whose metadata reply is lost answers `40003`, and
/// `lakesoul_transaction_commits_total` must count it as `unknown`, the
/// outcome the README defines for it, not as `failure`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_commit_reply_counts_as_unknown_outcome() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            create(h, "commit_metric_unknown", false).await?;
            // Fault windows on the shared metadata database are serialized.
            let _faults = METADATA_FAULTS.lock().await;
            let config: Config =
                pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
            let proxy = MetadataProxy::start(&config).await?;
            let writer = h
                .connect_peer_with_metadata(Some((proxy.addr, &config)))
                .await?;
            let metrics = h
                .last_peer_metrics_addr()
                .context("the peer coordinator exports metrics")?;
            const COMMITS: &str = "lakesoul_transaction_commits_total";
            let before_unknown = support::scrape_metric(metrics, COMMITS, &[("outcome", "unknown")])
                .await?
                .context("register_metrics exports outcome=unknown at zero")?;
            let before_failure = support::scrape_metric(metrics, COMMITS, &[("outcome", "failure")])
                .await?
                .context("register_metrics exports outcome=failure at zero")?;

            writer.batch_execute("BEGIN").await.context("BEGIN")?;
            writer
                .execute("INSERT INTO commit_metric_unknown VALUES (1, 1)", &[])
                .await
                .context("the block stages a row")?;
            proxy.drop_next_commit_reply();
            let error = writer
                .batch_execute("COMMIT")
                .await
                .expect_err("a lost metadata COMMIT reply must fail the client's COMMIT");
            ensure!(proxy.saw_commit(), "the metadata COMMIT reached the proxy");
            ensure_unknown_outcome(&error)?;

            let unknown = support::scrape_metric(metrics, COMMITS, &[("outcome", "unknown")])
                .await?
                .context("outcome=unknown is still exported")?;
            let failure = support::scrape_metric(metrics, COMMITS, &[("outcome", "failure")])
                .await?
                .context("outcome=failure is still exported")?;
            ensure!(
                unknown - before_unknown == 1.0 && failure == before_failure,
                "a 40003 COMMIT must count as outcome=unknown: \
                 unknown {before_unknown} -> {unknown}, failure {before_failure} -> {failure}"
            );
            Ok(())
        })
    })
    .await
}

/// `(partition, versions, data commits, committed data commits)` per
/// partition, read by the table's id from the primary metadata.
type Publication = Vec<(String, i64, i64, i64)>;

async fn create(h: &Harness, table: &str, primary_key: bool) -> Result<TableIdentity> {
    let key = if primary_key {
        ", PRIMARY KEY (id)"
    } else {
        ""
    };
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (id INTEGER NOT NULL, part INTEGER NOT NULL{key}) \
             PARTITIONED BY (part)"
        ))
        .await
        .with_context(|| format!("CREATE TABLE {table}"))?;
    h.table_identity(table).await
}

async fn publication(h: &Harness, id: &str) -> Result<Publication> {
    Ok(h.reference.query(
        "SELECT part, (SELECT count(*) FROM public.partition_info p WHERE p.table_id = $1 AND p.partition_desc = part),
            (SELECT count(*) FROM public.data_commit_info c WHERE c.table_id = $1 AND c.partition_desc = part),
            (SELECT count(*) FROM public.data_commit_info c WHERE c.table_id = $1 AND c.partition_desc = part AND c.committed)
         FROM (SELECT partition_desc AS part FROM public.partition_info WHERE table_id = $1
               UNION SELECT partition_desc AS part FROM public.data_commit_info WHERE table_id = $1) parts
         ORDER BY part",
        &[&id],
    ).await?.into_iter().map(|r| (r.get(0), r.get(1), r.get(2), r.get(3))).collect())
}

fn published(partitions: &[&str]) -> Publication {
    partitions
        .iter()
        .map(|part| (part.to_string(), 1, 1, 1))
        .collect()
}

async fn rows(client: &Client, table: &str) -> Result<Vec<(i32, i32)>> {
    Ok(client
        .query(&format!("SELECT id, part FROM {table} ORDER BY id"), &[])
        .await
        .with_context(|| format!("read {table}"))?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect())
}

fn state(error: &tokio_postgres::Error) -> Option<&str> {
    error.code().map(tokio_postgres::error::SqlState::code)
}

/// `40003`, worded for the `COMMIT` rather than for the INSERT path.
fn ensure_unknown_outcome(error: &tokio_postgres::Error) -> Result<()> {
    ensure!(
        state(error) == Some("40003"),
        "an unknown COMMIT outcome must be 40003, got {error:?}"
    );
    let message = error.as_db_error().map_or("", |db| db.message());
    ensure!(
        message.starts_with("COMMIT outcome is unknown") && !message.contains("INSERT"),
        "the 40003 message must speak for the COMMIT: {message}"
    );
    Ok(())
}

/// How many entries `information_schema.tables` lists for `table`.
async fn listed(client: &Client, table: &str) -> Result<i64> {
    Ok(client
        .query_one(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = $1",
            &[&table],
        )
        .await
        .with_context(|| format!("list {table}"))?
        .get(0))
}

/// A deadlock raised by the metadata `COMMIT` itself is a definite abort: the
/// client sees `40P01`, neither table gains a version, the block's staged files
/// are deleted and the committed ones keep their bytes.
async fn deadlock_at_commit_is_a_definite_abort(h: &Harness) -> Result<()> {
    let keyed = create(h, "commit_abort_keyed", true).await?;
    let append = create(h, "commit_abort_append", false).await?;
    h.lake
        .execute("INSERT INTO commit_abort_keyed VALUES (1, 1)", &[])
        .await?;
    h.lake
        .execute("INSERT INTO commit_abort_append VALUES (1, 1)", &[])
        .await?;
    let keyed_baseline = h.table_baseline(&keyed).await?;
    let append_baseline = h.table_baseline(&append).await?;
    ensure!(
        publication(h, &keyed.table_id).await? == published(&["part=1"])
            && publication(h, &append.table_id).await? == published(&["part=1"]),
        "the baseline is one published version per table"
    );

    let lake = h.connect_lake().await?;
    lake.batch_execute("BEGIN").await.context("BEGIN")?;
    lake.execute(
        "INSERT INTO commit_abort_keyed VALUES (10, 1), (20, 2)",
        &[],
    )
    .await
    .context("the block stages the keyed rows")?;
    lake.execute("INSERT INTO commit_abort_append VALUES (30, 1)", &[])
        .await
        .context("the block stages the appended row")?;
    let staged_keyed = h.files_since(&keyed_baseline).await?;
    let staged_append = h.files_since(&append_baseline).await?;
    ensure!(
        !staged_keyed.is_empty() && !staged_append.is_empty(),
        "the block staged files for both tables before COMMIT"
    );

    // The trigger fires only when the metadata transaction commits, after
    // both tables' partition versions were inserted; the append table's
    // version must roll back with the keyed one.
    let pid: i32 = h
        .reference
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let fault = format!("commit_abort_{pid}");
    // Trigger DDL on the shared table must not queue behind another suite's
    // gated partition insert.
    let faults = METADATA_FAULTS.lock().await;
    h.reference
        .batch_execute(&format!(
            "
        CREATE SEQUENCE public.{fault};
        CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.table_id = '{}' THEN
                PERFORM nextval('public.{fault}');
                RAISE deadlock_detected USING MESSAGE = 'injected at COMMIT';
            END IF;
            RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER {fault} AFTER INSERT ON public.partition_info
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.{fault}();",
            keyed.table_id
        ))
        .await?;
    let commit = lake.batch_execute("COMMIT").await;
    let fired = h
        .reference
        .query_one(
            &format!(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM public.{fault}"
            ),
            &[],
        )
        .await;
    h.reference
        .batch_execute(&format!(
            "DROP TRIGGER {fault} ON public.partition_info; \
             DROP FUNCTION public.{fault}(); DROP SEQUENCE public.{fault};"
        ))
        .await?;
    drop(faults);
    let fired: i64 = fired?.get(0);

    let error = commit
        .as_ref()
        .expect_err("a deadlock at the metadata COMMIT fails the block");
    ensure!(
        state(error) == Some("40P01"),
        "a definite abort keeps its SQLSTATE, got {error:?}"
    );
    // The first raise aborts the metadata transaction, and the block does not
    // publish again on its own.
    ensure!(
        fired == 1,
        "the fault fired once, at the block's only publication, got {fired}"
    );
    ensure!(
        publication(h, &keyed.table_id).await? == published(&["part=1"])
            && publication(h, &append.table_id).await? == published(&["part=1"]),
        "the aborted block published a version on some table"
    );
    // The abort deletes exactly the block's files and keeps committed bytes.
    h.reconcile(
        &keyed_baseline,
        &[Writer::new("block", Outcome::of(&commit), staged_keyed)],
    )
    .await?;
    h.reconcile(
        &append_baseline,
        &[Writer::new("block", Outcome::of(&commit), staged_append)],
    )
    .await?;
    ensure!(
        rows(&lake, "commit_abort_keyed").await? == [(1, 1)]
            && rows(&lake, "commit_abort_append").await? == [(1, 1)],
        "the aborted block's connection reads only the baseline"
    );
    // A read only proves the connection is not in a failed block. The failed
    // COMMIT ended the block: the next INSERT autocommits, so another
    // connection sees it at once.
    lake.execute("INSERT INTO commit_abort_append VALUES (40, 1)", &[])
        .await
        .context("the connection runs a statement after the failed COMMIT")?;
    ensure!(
        rows(&h.lake, "commit_abort_append").await? == [(1, 1), (40, 1)],
        "the connection is still inside a block after the failed COMMIT"
    );
    eprintln!(
        "sql-compat case=commit-deadlock sqlstate=40P01 outcome=two-tables-rolled-back-files-deleted"
    );
    Ok(())
}

/// The metadata `COMMIT` succeeds but its reply is lost: the client sees
/// `40003`, both tables are published exactly once, the files stay, and the
/// connection leaves the block.
async fn lost_commit_reply_is_an_unknown_outcome(h: &Harness) -> Result<()> {
    let keyed = create(h, "commit_unknown_keyed", true).await?;
    let append = create(h, "commit_unknown_append", false).await?;
    let keyed_baseline = h.table_baseline(&keyed).await?;
    let append_baseline = h.table_baseline(&append).await?;
    let config: Config =
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
    let proxy = MetadataProxy::start(&config).await?;
    let writer = h
        .connect_peer_with_metadata(Some((proxy.addr, &config)))
        .await?;

    writer.batch_execute("BEGIN").await.context("BEGIN")?;
    writer
        .execute(
            "INSERT INTO commit_unknown_keyed VALUES (10, 1), (20, 2)",
            &[],
        )
        .await
        .context("the block stages the keyed rows")?;
    writer
        .execute("INSERT INTO commit_unknown_append VALUES (30, 1)", &[])
        .await
        .context("the block stages the appended row")?;
    let staged_keyed = h.table_file_bytes("commit_unknown_keyed").await?;
    let staged_append = h.table_file_bytes("commit_unknown_append").await?;
    ensure!(
        !staged_keyed.is_empty() && !staged_append.is_empty(),
        "the block staged files for both tables"
    );
    ensure!(
        publication(h, &keyed.table_id).await?.is_empty()
            && publication(h, &append.table_id).await?.is_empty(),
        "nothing is published before COMMIT"
    );

    proxy.drop_next_commit_reply();
    let commit = writer.batch_execute("COMMIT").await;
    let error = commit
        .as_ref()
        .expect_err("a lost metadata COMMIT reply must fail the client's COMMIT");
    ensure!(
        proxy.saw_commit(),
        "the proxy must see the metadata COMMIT succeed before dropping its reply: {error:?}"
    );
    ensure_unknown_outcome(error)?;
    // Published once: no replay of the block after the lost reply.
    ensure!(
        publication(h, &keyed.table_id).await? == published(&["part=1", "part=2"])
            && publication(h, &append.table_id).await? == published(&["part=1"]),
        "the lost reply caused an extra or a missing publication"
    );
    for (baseline, staged) in [
        (&keyed_baseline, &staged_keyed),
        (&append_baseline, &staged_append),
    ] {
        h.reconcile(
            baseline,
            &[Writer::new(
                "block",
                Outcome::of(&commit),
                staged.keys().cloned().collect(),
            )],
        )
        .await?;
    }
    ensure!(
        h.table_file_bytes("commit_unknown_keyed").await? == staged_keyed
            && h.table_file_bytes("commit_unknown_append").await? == staged_append,
        "files that may be published must be kept unchanged"
    );
    let reader = h.connect_lake().await?;
    ensure!(
        rows(&reader, "commit_unknown_keyed").await? == [(10, 1), (20, 2)]
            && rows(&reader, "commit_unknown_append").await? == [(30, 1)],
        "a new connection reads the published block once"
    );
    // The failed COMMIT ended the block: the writer's next INSERT autocommits,
    // so another connection sees it at once.
    writer
        .execute("INSERT INTO commit_unknown_append VALUES (40, 1)", &[])
        .await
        .context("the writer runs a statement after the unknown COMMIT")?;
    ensure!(
        rows(&reader, "commit_unknown_append").await? == [(30, 1), (40, 1)],
        "the writer is still inside a block after the failed COMMIT"
    );
    eprintln!(
        "sql-compat case=commit-lost-reply sqlstate=40003 outcome=two-tables-published-once-files-kept"
    );
    Ok(())
}

/// A block creates a table and loses its `COMMIT` reply. The table may exist,
/// so the coordinator reloads its catalog before answering `40003`: a client
/// that checks on the same connection, as the error tells it to, finds the
/// table instead of the pre-`COMMIT` listing, which would invite a replay.
async fn lost_commit_reply_reloads_the_catalog(h: &Harness) -> Result<()> {
    let table = "commit_unknown_created";
    let config: Config =
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
    let proxy = MetadataProxy::start(&config).await?;
    let writer = h
        .connect_peer_with_metadata(Some((proxy.addr, &config)))
        .await?;
    // Load this coordinator's catalog view first, so the check after the
    // COMMIT passes only through a reload rather than a first load.
    ensure!(
        listed(&writer, table).await? == 0,
        "the table does not exist before the block"
    );

    writer.batch_execute("BEGIN").await.context("BEGIN")?;
    writer
        .batch_execute(&format!(
            "CREATE TABLE {table} (id INTEGER NOT NULL, part INTEGER NOT NULL) \
             PARTITIONED BY (part)"
        ))
        .await
        .context("the block stages its CREATE TABLE")?;
    writer
        .execute(&format!("INSERT INTO {table} VALUES (50, 1)"), &[])
        .await
        .context("the block writes into the table it created")?;

    proxy.drop_next_commit_reply();
    let error = writer
        .batch_execute("COMMIT")
        .await
        .expect_err("a lost metadata COMMIT reply must fail the client's COMMIT");
    ensure!(
        proxy.saw_commit(),
        "the proxy must see the metadata COMMIT succeed before dropping its reply: {error:?}"
    );
    ensure_unknown_outcome(&error)?;
    let ids: Vec<String> = h
        .reference
        .query(
            "SELECT table_id FROM public.table_info \
             WHERE table_namespace = $1 AND table_name = $2",
            &[&h.lake_namespace, &table],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    ensure!(
        ids.len() == 1,
        "the block's CREATE TABLE is published exactly once, got {ids:?}"
    );
    ensure!(
        publication(h, &ids[0]).await? == published(&["part=1"]),
        "the block's write into the new table is published exactly once"
    );
    ensure!(
        listed(&writer, table).await? == 1,
        "the writer's coordinator still lists the catalog from before the COMMIT"
    );
    ensure!(
        rows(&writer, table).await? == [(50, 1)],
        "the writer reads the published table"
    );
    eprintln!(
        "sql-compat case=commit-lost-reply-ddl sqlstate=40003 outcome=catalog-reloaded"
    );
    Ok(())
}
