// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `LakeSoulTable::commit_flush_result` publishes one flush atomically.
//!
//! A native writer flush can produce files for several range partitions. A
//! metadata trigger rejects every partition insert once the table already has
//! a partition row in the current transaction, so a single publication
//! transaction for both partitions fails and neither becomes visible. The
//! previous per-partition loop committed the first partition before failing
//! the second, independent of the `HashMap` iteration order.

use std::collections::HashMap;
use std::time::SystemTime;

use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_io::writer::async_writer::FlushOutput;
use object_store::ObjectMeta;

use crate::metadata_faults::METADATA_FAULTS;
use crate::support::{self, Harness};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_flush_commit_contract() -> Result<()> {
    support::run_suite(|h| Box::pin(async move { publication_is_atomic(h).await })).await
}

fn output(partition_desc: &str, path: &str) -> FlushOutput {
    FlushOutput {
        partition_desc: partition_desc.to_string(),
        file_path: path.to_string(),
        object_meta: ObjectMeta {
            location: object_store::path::Path::from(path),
            last_modified: DateTime::<Utc>::from(SystemTime::UNIX_EPOCH),
            size: 1,
            e_tag: None,
            version: None,
        },
        file_exist_cols: vec!["id".to_string(), "part".to_string()],
        row_count: 1,
        other_info: HashMap::new(),
    }
}

async fn publication_is_atomic(h: &Harness) -> Result<()> {
    let table = "native_flush_atomic";
    h.lake
        .batch_execute(&format!(
            "CREATE TABLE {table} (id INTEGER NOT NULL, part INTEGER NOT NULL) \
             PARTITIONED BY (part) WITH (file_format = 'parquet')"
        ))
        .await?;
    let identity = h.table_identity(table).await?;
    let lake_table = LakeSoulTable::for_namespace_and_name(
        &h.lake_namespace,
        table,
        Some(h.meta().clone()),
    )
    .await
    .map_err(|error| anyhow::anyhow!("load table: {error:?}"))?;

    let pid: i32 = h
        .reference
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let fault = format!("native_flush_atomic_{pid}");
    // Trigger DDL on the shared table must not queue behind another suite's
    // gated partition insert.
    let faults = METADATA_FAULTS.lock().await;
    h.register_metadata_fault(&fault, "partition_info");
    h.reference
        .batch_execute(&format!(
            "
        CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            IF NEW.table_id = '{}' AND EXISTS (
                SELECT 1 FROM public.partition_info WHERE table_id = NEW.table_id
            ) THEN
                RAISE EXCEPTION USING MESSAGE = 'injected on a second partition row';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER {fault} BEFORE INSERT ON public.partition_info
            FOR EACH ROW EXECUTE FUNCTION public.{fault}();",
            identity.table_id
        ))
        .await?;

    let prefix = format!("{}/native_flush_atomic", h.warehouse_dir.display());
    let outputs = vec![
        output("part=1", &format!("{prefix}/part=1/fake.parquet")),
        output("part=2", &format!("{prefix}/part=2/fake.parquet")),
    ];
    let result = lake_table.commit_flush_result(outputs).await;
    let partitions: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.partition_info WHERE table_id = $1",
            &[&identity.table_id],
        )
        .await?
        .get(0);
    let committed: i64 = h
        .reference
        .query_one(
            "SELECT count(*) FROM public.data_commit_info \
             WHERE table_id = $1 AND committed",
            &[&identity.table_id],
        )
        .await?
        .get(0);

    let cleanup = h
        .reference
        .batch_execute(&format!(
            "DROP TRIGGER {fault} ON public.partition_info; \
             DROP FUNCTION public.{fault}();"
        ))
        .await;
    h.forget_metadata_fault(&fault);
    drop(faults);
    cleanup?;

    let error = result.expect_err(&format!(
        "injected second partition must fail the flush (partitions={partitions}, \
         committed={committed})"
    ));
    ensure!(
        format!("{error:?}").contains("injected on a second partition row"),
        "unexpected error: {error:?}"
    );
    ensure!(
        partitions == 0,
        "failed flush published partition rows: {partitions}"
    );
    ensure!(
        committed == 0,
        "failed flush marked data commits published: {committed}"
    );
    Ok(())
}
