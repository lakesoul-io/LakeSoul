// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! One native flush publishes all range partitions or none. A rejected write
//! must not leave unpublished data commits that block partition TTL cleanup.

use std::sync::Arc;

use anyhow::{Result, ensure};
use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_io::writer::async_writer::FlushOutput;
use object_store::ObjectMeta;
use uuid::Uuid;

use crate::metadata_faults::METADATA_FAULTS;
use crate::support::{self, Harness, TableIdentity};

async fn load(h: &Harness, table: &str) -> Result<LakeSoulTable> {
    LakeSoulTable::for_namespace_and_name(
        &h.lake_namespace,
        table,
        Some(h.meta().clone()),
    )
    .await
    .map_err(|error| anyhow::anyhow!("load table: {error:?}"))
}

/// Reject a partition insert after `allowed` rows, regardless of partition
/// iteration order. The trigger sees earlier inserts in the same transaction
/// as well as rows already committed by the old per-partition loop.
async fn reject_publication<E: std::fmt::Debug>(
    h: &Harness,
    identity: &TableIdentity,
    allowed: i64,
    write: impl Future<Output = Result<(), E>>,
) -> Result<()> {
    let fault = format!("native_flush_{}", Uuid::new_v4().simple());
    let _faults = METADATA_FAULTS.lock().await;
    h.register_metadata_fault(&fault, "partition_info");
    h.reference
        .batch_execute(&format!(
            "CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                IF NEW.table_id = '{}' AND (
                    SELECT count(*) FROM public.partition_info WHERE table_id = NEW.table_id
                ) >= {allowed} THEN
                    RAISE EXCEPTION 'injected native publication failure';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER {fault} BEFORE INSERT ON public.partition_info
                FOR EACH ROW EXECUTE FUNCTION public.{fault}();",
            identity.table_id
        ))
        .await?;
    let result = write.await;
    h.reference
        .batch_execute(&format!(
            "DROP TRIGGER {fault} ON public.partition_info; DROP FUNCTION public.{fault}();"
        ))
        .await?;
    h.forget_metadata_fault(&fault);

    let error = result.expect_err("the publication trigger must reject this write");
    ensure!(
        format!("{error:?}").contains("injected native publication failure"),
        "unexpected error: {error:?}"
    );
    let rows = h.identity_rows(identity).await?;
    ensure!(rows.partition_info == 0, "partial publication: {rows}");
    ensure!(rows.data_commit_info == 0, "leaked staged commits: {rows}");
    Ok(())
}

fn output(part: i32) -> FlushOutput {
    let partition_desc = format!("part={part}");
    let file_path = format!("{partition_desc}/fake.parquet");
    FlushOutput {
        partition_desc,
        object_meta: ObjectMeta {
            location: object_store::path::Path::from(file_path.as_str()),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 1,
            e_tag: None,
            version: None,
        },
        file_path,
        file_exist_cols: vec!["id".to_string(), "part".to_string()],
        row_count: 1,
        other_info: Default::default(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_flush_commit_contract() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            let name = "native_flush_atomic";
            h.lake
                .batch_execute(&format!(
                    "CREATE TABLE {name} (id INTEGER NOT NULL, part INTEGER NOT NULL) \
                 PARTITIONED BY (part) WITH (file_format = 'parquet')"
                ))
                .await?;
            let identity = h.table_identity(name).await?;
            let table = load(h, name).await?;
            let flush = || table.commit_flush_result(vec![output(1), output(2)]);
            reject_publication(h, &identity, 1, flush()).await?;

            // The same batch succeeds once the fault is removed.
            flush()
                .await
                .map_err(|error| anyhow::anyhow!("flush: {error:?}"))?;
            let rows = h.identity_rows(&identity).await?;
            ensure!(
                rows.partition_info == 2 && rows.data_commit_info == 2,
                "{rows}"
            );
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_write_exec_failure_cleans_staged() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            let name = "native_write_exec_cleanup";
            h.lake.batch_execute(&format!(
                "CREATE TABLE {name} (id BIGINT NOT NULL, val INTEGER) WITH (file_format = 'parquet')"
            )).await?;
            let identity = h.table_identity(name).await?;
            let table = load(h, name).await?;
            let batch = RecordBatch::try_from_iter_with_nullable([
                ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef, false),
                ("val", Arc::new(Int32Array::from(vec![10])) as ArrayRef, true),
            ])?;
            let before = h.table_file_bytes(name).await?;
            reject_publication(h, &identity, 0, table.execute_upsert(batch)).await?;
            ensure!(h.table_file_bytes(name).await? == before, "leaked data files");
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cleanup_preserves_committed_pinned_and_unrelated_rows() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute("CREATE TABLE native_cleanup_scope (id BIGINT)")
                .await?;
            let table_id = h.table_identity("native_cleanup_scope").await?.table_id;
            let owned = Uuid::new_v4();
            let committed = Uuid::new_v4();
            let pinned = Uuid::new_v4();
            let other = Uuid::new_v4();
            h.reference
                .execute(
                    "INSERT INTO public.data_commit_info \
                     (table_id, partition_desc, commit_id, committed, pinned) VALUES \
                     ($1, 'part=1', $2, false, false), ($1, 'part=2', $2, false, false), \
                     ($1, 'part=1', $3, true, false), ($1, 'part=1', $4, false, true), \
                     ($1, 'part=1', $5, false, false)",
                    &[&table_id, &owned, &committed, &pinned, &other],
                )
                .await?;
            let ids = [owned, committed, pinned].map(|id| ("part=1".to_string(), id));
            let deleted = h.meta().delete_staged_data_commit_infos(&table_id, &ids).await?;
            ensure!(deleted == 1, "deleted {deleted} rows instead of one");
            let rows = h.reference.query(
                "SELECT partition_desc, commit_id FROM public.data_commit_info WHERE table_id = $1",
                &[&table_id],
            ).await?;
            ensure!(rows.len() == 4);
            ensure!(rows.iter().all(|row| row.get::<_, &str>(0) != "part=1"
                || row.get::<_, Uuid>(1) != owned));
            Ok(())
        })
    })
    .await
}
