// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The harness deletes a metadata namespace only after every table in it is
//! dropped and no row of those tables remains.
//!
//! Removing `table_info` cascades to the commit rows, but leaves the table's
//! name, path and partition rows. Cleanup lists tables through `table_info`,
//! so it attempts no drop and sees no drop error. The residue check must
//! detect the remaining rows and keep the namespace. The test then removes
//! the leftovers itself.
//!
//! A table dropped mid-run leaves no row to find its id by at all, so the
//! residue check also counts the ids the suite captured.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail, ensure};
use lakesoul_metadata::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
use tokio_postgres::{Client, Config, NoTls};

use crate::metadata_faults::WriterGate;
use crate::support;

const TABLE: &str = "cleanup_orphan";
const DROPPED: &str = "cleanup_dropped";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leftover_metadata_keeps_the_namespace() -> Result<()> {
    let recorded: Arc<Mutex<Option<(String, String)>>> = Arc::default();
    let record = Arc::clone(&recorded);
    eprintln!("harness self-test: the cleanup failure reported next is expected");
    let result = support::run_suite(move |h| {
        Box::pin(async move {
            h.lake
                .batch_execute(&format!(
                    "CREATE TABLE {TABLE} (id BIGINT PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("create the orphan table")?;
            h.lake
                .batch_execute(&format!("INSERT INTO {TABLE} VALUES (1, 1)"))
                .await
                .context("give the orphan table partition and commit rows")?;
            let table_id: String = h
                .reference
                .query_one(
                    "DELETE FROM public.table_info \
                     WHERE table_namespace = $1 AND table_name = $2 RETURNING table_id",
                    &[&h.lake_namespace, &TABLE],
                )
                .await
                .context("delete the orphan's table_info row")?
                .get(0);
            *record.lock().unwrap() = Some((h.lake_namespace.clone(), table_id));
            Ok(())
        })
    })
    .await;
    let (namespace, table_id) =
        recorded.lock().unwrap().take().with_context(|| {
            format!("the suite did not record its orphan: {result:?}")
        })?;

    let (client, driver) = connect_metadata().await?;
    let checked = check(&client, &namespace, &table_id, result).await;
    // Remove what the run deliberately left, whatever the check concluded.
    let reclaimed = reclaim(&client, &namespace, &table_id).await;
    drop(client);
    let _ = driver.await;
    checked?;
    reclaimed
}

/// A partition row left under the id of a table the suite dropped keeps the
/// namespace. Without the captured ids, nothing names that id any more: the
/// run passed and deleted the namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_dropped_table_keep_the_namespace() -> Result<()> {
    let recorded: Arc<Mutex<Option<(String, String)>>> = Arc::default();
    let record = Arc::clone(&recorded);
    eprintln!("harness self-test: the cleanup failure reported next is expected");
    let result = support::run_suite(move |h| {
        Box::pin(async move {
            h.lake
                .batch_execute(&format!(
                    "CREATE TABLE {DROPPED} (id BIGINT PRIMARY KEY, val BIGINT)"
                ))
                .await
                .context("create the table to drop")?;
            h.lake
                .batch_execute(&format!("INSERT INTO {DROPPED} VALUES (1, 1)"))
                .await
                .context("give the table partition and commit rows")?;
            let identity = h.table_identity(DROPPED).await?;
            h.lake
                .batch_execute(&format!("DROP TABLE {DROPPED}"))
                .await
                .context("drop the table")?;
            h.assert_dropped(&identity)
                .await
                .context("the DROP itself cascades")?;
            // Stand in for a cascade that missed one row.
            h.leave_partition_row(&identity.table_id).await?;
            *record.lock().unwrap() = Some((h.lake_namespace.clone(), identity.table_id));
            Ok(())
        })
    })
    .await;
    let (namespace, table_id) = recorded.lock().unwrap().take().with_context(|| {
        format!("the suite did not record the dropped table: {result:?}")
    })?;

    let (client, driver) = connect_metadata().await?;
    let checked = async {
        let error = match result {
            Ok(()) => {
                bail!("cleanup accepted a partition row of dropped table {table_id}")
            }
            Err(error) => format!("{error:#}"),
        };
        let residue = format!(
            "metadata rows remain for {namespace}: table_info=0 table_name_id=0 \
             table_path_id=0 partition_info=1 data_commit_info=0"
        );
        ensure!(
            error.contains(&residue),
            "cleanup did not report the residue `{residue}`: {error}"
        );
        ensure!(
            error.contains(&format!("metadata namespace {namespace} kept")),
            "cleanup did not report keeping {namespace}: {error}"
        );
        let kept: i64 = client
            .query_one(
                "SELECT count(*) FROM public.namespace WHERE namespace = $1",
                &[&namespace],
            )
            .await?
            .get(0);
        ensure!(kept == 1, "namespace {namespace} was deleted: {error}");
        eprintln!("PASS case=cleanup-checks-dropped-table-ids {residue}");
        Ok::<_, anyhow::Error>(())
    }
    .await;
    // Remove what the run deliberately left, whatever the check concluded.
    let reclaimed = async {
        client
            .execute(
                "DELETE FROM public.partition_info WHERE table_id = $1",
                &[&table_id],
            )
            .await
            .context("reclaim the leftover partition row")?;
        client
            .execute(
                "DELETE FROM public.namespace WHERE namespace = $1",
                &[&namespace],
            )
            .await?;
        let left = counts(&client, &namespace, &table_id).await?;
        ensure!(
            left == OrphanRows::default(),
            "the self-test left metadata rows behind: {left:?}"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    drop(client);
    let _ = driver.await;
    checked?;
    reclaimed
}

/// A fault trigger whose case never reached its removal (a timeout or a
/// panic) is dropped at teardown, and the run fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gate_left_installed_is_dropped_at_teardown() -> Result<()> {
    let recorded: Arc<Mutex<Option<String>>> = Arc::default();
    let record = Arc::clone(&recorded);
    eprintln!("harness self-test: the cleanup failure reported next is expected");
    let result = support::run_exclusive_suite(move |h| {
        Box::pin(async move {
            let identity = h.table_identity("pk_items").await?;
            let gate = WriterGate::hold(h, &identity.table_id).await?;
            *record.lock().unwrap() = Some(gate.name().to_owned());
            // Leave without removing the gate, as a cancelled case would.
            drop(gate);
            Ok(())
        })
    })
    .await;
    let fault = recorded
        .lock()
        .unwrap()
        .take()
        .with_context(|| format!("the suite did not record its gate: {result:?}"))?;
    let error = match result {
        Ok(()) => bail!("teardown accepted the gate {fault} left installed"),
        Err(error) => format!("{error:#}"),
    };
    ensure!(
        error.contains(&format!(
            "metadata fault {fault} on partition_info was still installed; dropped at teardown"
        )),
        "teardown did not report the gate {fault}: {error}"
    );
    let (client, driver) = connect_metadata().await?;
    let left: i64 = client
        .query_one(
            "SELECT (SELECT count(*) FROM pg_trigger WHERE tgname = $1) \
                  + (SELECT count(*) FROM pg_proc WHERE proname = $1) \
                  + (SELECT count(*) FROM pg_class WHERE relname = $1)",
            &[&fault],
        )
        .await?
        .get(0);
    drop(client);
    let _ = driver.await;
    ensure!(left == 0, "teardown left {left} objects of gate {fault}");
    eprintln!("PASS case=cleanup-drops-leftover-gate");
    Ok(())
}

async fn connect_metadata() -> Result<(Client, tokio::task::JoinHandle<()>)> {
    let config: Config =
        pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?.parse()?;
    let (client, connection) = config.connect(NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok((client, driver))
}

/// The test's own count of the orphan's metadata rows, independent of the
/// harness's residue query it checks: the namespace row, the namespace's
/// `table_info` rows, and the orphan id's rows in the other four tables.
#[derive(Debug, Default, PartialEq, Eq)]
struct OrphanRows {
    namespace: i64,
    table_info: i64,
    table_name_id: i64,
    table_path_id: i64,
    partition_info: i64,
    data_commit_info: i64,
}

async fn counts(client: &Client, namespace: &str, table_id: &str) -> Result<OrphanRows> {
    let row = client
        .query_one(
            "SELECT
                 (SELECT count(*) FROM public.namespace WHERE namespace = $1),
                 (SELECT count(*) FROM public.table_info WHERE table_namespace = $1),
                 (SELECT count(*) FROM public.table_name_id WHERE table_id = $2),
                 (SELECT count(*) FROM public.table_path_id WHERE table_id = $2),
                 (SELECT count(*) FROM public.partition_info WHERE table_id = $2),
                 (SELECT count(*) FROM public.data_commit_info WHERE table_id = $2)",
            &[&namespace, &table_id],
        )
        .await?;
    Ok(OrphanRows {
        namespace: row.try_get(0)?,
        table_info: row.try_get(1)?,
        table_name_id: row.try_get(2)?,
        table_path_id: row.try_get(3)?,
        partition_info: row.try_get(4)?,
        data_commit_info: row.try_get(5)?,
    })
}

async fn check(
    client: &Client,
    namespace: &str,
    table_id: &str,
    result: Result<()>,
) -> Result<()> {
    let error = match result {
        Ok(()) => anyhow::bail!("cleanup accepted leftover metadata rows of {namespace}"),
        Err(error) => format!("{error:#}"),
    };
    let rows = counts(client, namespace, table_id).await?;
    ensure!(
        rows.namespace == 1,
        "namespace {namespace} was deleted: {error}"
    );
    ensure!(
        rows.table_info == 0,
        "the fixture tables of {namespace} were not dropped: {error}"
    );
    ensure!(
        rows.table_name_id == 1 && rows.table_path_id == 1 && rows.partition_info > 0,
        "the orphan lost rows before the check: {rows:?}"
    );
    ensure!(
        rows.data_commit_info == 0,
        "deleting table_info did not cascade to the orphan's commits: {rows:?}"
    );
    let residue = format!(
        "metadata rows remain for {namespace}: table_info=0 table_name_id={} \
         table_path_id={} partition_info={} data_commit_info={}",
        rows.table_name_id,
        rows.table_path_id,
        rows.partition_info,
        rows.data_commit_info
    );
    ensure!(
        error.contains(&residue),
        "cleanup did not report the residue `{residue}`: {error}"
    );
    ensure!(
        error.contains(&format!("metadata namespace {namespace} kept")),
        "cleanup did not report keeping {namespace}: {error}"
    );
    ensure!(
        !error.contains(&format!("drop metadata table {namespace}.{TABLE}")),
        "cleanup attempted a drop it cannot see, so the residue check was not \
         what caught the orphan: {error}"
    );
    eprintln!("PASS case=cleanup-keeps-namespace {residue}");
    Ok(())
}

async fn reclaim(client: &Client, namespace: &str, table_id: &str) -> Result<()> {
    for table in [
        "table_name_id",
        "table_path_id",
        "partition_info",
        "data_commit_info",
    ] {
        client
            .execute(
                &format!("DELETE FROM public.{table} WHERE table_id = $1"),
                &[&table_id],
            )
            .await
            .with_context(|| format!("reclaim {table} rows of {table_id}"))?;
    }
    client
        .execute(
            "DELETE FROM public.table_info WHERE table_namespace = $1",
            &[&namespace],
        )
        .await?;
    client
        .execute(
            "DELETE FROM public.namespace WHERE namespace = $1",
            &[&namespace],
        )
        .await?;
    let left = counts(client, namespace, table_id).await?;
    ensure!(
        left == OrphanRows::default(),
        "the self-test left metadata rows behind: {left:?}"
    );
    Ok(())
}
