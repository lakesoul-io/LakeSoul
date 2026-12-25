// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end text maintenance worker contracts: per-column queue execution,
//! rolling-upgrade lease coordination, and the old-schema fallback.

use crate::support;

use anyhow::{Context, Result, ensure};
use lakesoul_common::IndexKind;
use lakesoul_metadata::QueryType;
use lakesoul_metadata::text_maintenance::{
    TEXT_INDEX_EPOCH, TextMaintenanceState, text_target,
};

const TABLE: &str = "text_queue_worker";

async fn scalar_i64(h: &support::Harness, sql: &str, table_id: &str) -> Result<i64> {
    let pool = h.meta().pooled_client();
    let guard = pool.lock().await;
    let row = guard
        .query_opt(sql, QueryType::RO, &[&table_id])
        .await?
        .expect("scalar row");
    Ok(row.get(0))
}

async fn text_ids(h: &support::Harness) -> Result<Vec<i64>> {
    Ok(h.lake
        .query(
            "SELECT id FROM text_queue_worker \
             WHERE text_match(body, 'apple') ORDER BY id",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get::<_, i64>(0))
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_queue_worker_builds_targets_and_falls_back_on_old_schema() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            h.lake
                .batch_execute(
                    "CREATE TABLE text_queue_worker (\
                       id BIGINT NOT NULL PRIMARY KEY, body TEXT)\
                     WITH (text_index_columns = '[{\"column\":\"body\"}]',\
                           index_maintenance = 'deferred')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO text_queue_worker VALUES \
                       (1, 'apple pie'), (2, 'banana bread'), (3, 'apple juice')",
                )
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(TABLE, &h.lake_namespace)
                .await?
                .context("deferred text table metadata")?;
            let table_id = info.table_id.clone();
            let target = text_target("body")?;
            let partitions = h.meta().get_all_partition_info(&table_id).await?;
            ensure!(!partitions.is_empty(), "table should have partitions");

            // While an old rolling-upgrade text worker owns the shared lease,
            // the new queue worker must not reconcile or build.
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                guard
                    .execute(
                        "insert into maintenance.lease \
                           (name, owner, lease_expires_at, updated_at) \
                         values ('index-maintenance', 'rolling-old-worker', \
                                 (extract(epoch from clock_timestamp()) * 1000)::bigint + 120000, \
                                 (extract(epoch from clock_timestamp()) * 1000)::bigint) \
                         on conflict (name) do update set \
                           owner = excluded.owner, \
                           lease_expires_at = excluded.lease_expires_at, \
                           updated_at = excluded.updated_at",
                        QueryType::RW,
                        &[],
                    )
                    .await?;
            }
            let blocked = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                blocked == 0,
                "queue worker must yield to the legacy lease, built {blocked}"
            );
            ensure!(
                scalar_i64(
                    h,
                    "select count(*) from public.text_maintenance_queue where table_id = $1",
                    &table_id,
                )
                .await?
                    == 0,
                "no target may be enqueued while another text worker owns the lease"
            );
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                guard
                    .execute(
                        "delete from maintenance.lease \
                         where name = 'index-maintenance' and owner = 'rolling-old-worker'",
                        QueryType::RW,
                        &[],
                    )
                    .await?;
            }

            // Queue mode: reconcile per-column targets, build only them, and
            // complete the durable target rows.
            let built = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(built > 0, "queue worker should build at least one shard");
            ensure!(
                text_ids(h).await? == vec![1, 3],
                "queue-built index must serve text_match(apple)"
            );
            let mut built_partitions = 0usize;
            for partition in &partitions {
                let status = h
                    .meta()
                    .text_maintenance_status(&table_id, &partition.partition_desc, &target)
                    .await?
                    .context("text target row after queue build")?;
                ensure!(
                    status.state == TextMaintenanceState::Idle,
                    "target must be idle after a healthy build: {status:?}"
                );
                ensure!(
                    status.completed_source_version == partition.version
                        && status.completed_index_epoch == TEXT_INDEX_EPOCH,
                    "target completion must advance to the partition version: {status:?}"
                );
                ensure!(
                    status.requested_actions.bits() == 0 && status.attempts == 0,
                    "completed target must clear requested work and attempts: {status:?}"
                );
                let receipt = &status.progress["targets"]
                    [format!("v{}:e{}", partition.version, TEXT_INDEX_EPOCH)];
                ensure!(
                    receipt["phase"] == "text_catchup",
                    "missing catch-up receipt: {receipt}"
                );
                ensure!(
                    receipt["text_config"]["column"] == "body"
                        && receipt["text_config"]["analyzers"][0]["tokenizer"] == "jieba",
                    "receipt must record the configuration identity: {receipt}"
                );
                if receipt["built_shards"].as_u64().unwrap_or(0) > 0 {
                    built_partitions += 1;
                }
            }
            ensure!(
                built_partitions > 0,
                "at least one partition should report built shards"
            );
            ensure!(
                scalar_i64(
                    h,
                    "select count(*) from public.maintenance_queue where table_id = $1",
                    &table_id,
                )
                .await?
                    == 0,
                "queue mode must not write the legacy vector queue"
            );
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                let owner = guard
                    .query_opt(
                        "select owner from maintenance.lease where name = 'index-maintenance'",
                        QueryType::RO,
                        &[],
                    )
                    .await?
                    .and_then(|row| row.get::<_, Option<String>>(0));
                ensure!(owner.is_none(), "queue pass must release the shared lease");
            }

            // Old-schema fallback: hide the new queue relation to model a
            // pre-migration database and run the legacy scan-and-lease path.
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                guard
                    .batch_execute(
                        "alter table public.text_maintenance_queue \
                         rename to text_maintenance_queue_compat_hidden",
                        QueryType::RW,
                    )
                    .await?;
            }
            h.lake
                .batch_execute("INSERT INTO text_queue_worker VALUES (4, 'apple crumble')")
                .await?;
            let fallback = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await;
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                guard
                    .batch_execute(
                        "alter table public.text_maintenance_queue_compat_hidden \
                         rename to text_maintenance_queue",
                        QueryType::RW,
                    )
                    .await?;
            }
            let fallback_built = fallback.map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                fallback_built > 0,
                "legacy fallback should build the pending delta"
            );
            ensure!(
                text_ids(h).await? == vec![1, 3, 4],
                "legacy fallback index must serve the new row"
            );
            ensure!(
                scalar_i64(
                    h,
                    "select count(*) from public.text_maintenance_queue where table_id = $1",
                    &table_id,
                )
                .await?
                    == partitions.len() as i64,
                "legacy fallback must leave existing text queue rows untouched"
            );

            // After restoring the relation, the queue worker reconciles the
            // version that the fallback built.  It must reuse the covered
            // index and advance the target without rebuilding or dropping it.
            let handoff = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                handoff == 0,
                "covered fallback index must not be rebuilt during queue handoff: {handoff}"
            );
            ensure!(
                text_ids(h).await? == vec![1, 3, 4],
                "search must stay correct after queue handoff"
            );
            let after = h.meta().get_all_partition_info(&table_id).await?;
            for partition in &after {
                let status = h
                    .meta()
                    .text_maintenance_status(&table_id, &partition.partition_desc, &target)
                    .await?
                    .context("text target row after handoff")?;
                ensure!(
                    status.state == TextMaintenanceState::Idle
                        && status.completed_source_version == partition.version,
                    "queue handoff must advance the target: {status:?}"
                );
            }

            // A configuration change does not advance the source version.
            // Put a receipt with a different analyzer in the target progress
            // and confirm that reconcile surfaces the target and the executor
            // replaces the shards (and receipt) with a full rebuild from
            // active files instead of mixing configurations with a delta.
            let mismatched = serde_json::json!({
                "targets": {
                    "stale": {
                        "phase": "text_catchup",
                        "column": "body",
                        "target": "text:body",
                        "text_config": {
                            "column": "body",
                            "analyzers": [{
                                "tokenizer": "default",
                                "with_positions": true,
                                "stored": false
                            }],
                            "partitions": "",
                            "table_schema": "",
                            "cdc_change_column": null,
                            "table_schema_arrow_ipc_json_hash": ""
                        }
                    }
                }
            });
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                let changed = guard
                    .execute(
                        "update public.text_maintenance_queue set progress = $2::text::jsonb \
                         where table_id = $1 and target = 'text:body'",
                        QueryType::RW,
                        &[&table_id, &mismatched.to_string()],
                    )
                    .await?;
                ensure!(
                    changed == partitions.len() as u64,
                    "expected one target row per partition, updated {changed}"
                );
            }
            let mismatch_built = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                mismatch_built >= partitions.len(),
                "configuration mismatch must trigger a full target rebuild: {mismatch_built}"
            );
            ensure!(
                text_ids(h).await? == vec![1, 3, 4],
                "the rebuilt index must keep serving the same rows"
            );
            let rebuilt = h
                .meta()
                .text_maintenance_status(
                    &table_id,
                    &after[0].partition_desc,
                    &target,
                )
                .await?
                .context("text target row after configuration rebuild")?;
            ensure!(
                rebuilt.state == TextMaintenanceState::Idle
                    && rebuilt.attempts == 0
                    && rebuilt.last_error.is_none(),
                "configuration mismatch must rebuild and complete cleanly: {rebuilt:?}"
            );
            ensure!(
                rebuilt.completed_source_version == after[0].version,
                "completion must remain at the current source version: {rebuilt:?}"
            );
            let rebuilt_receipt = &rebuilt.progress["targets"]
                [format!("v{}:e{}", after[0].version, TEXT_INDEX_EPOCH)];
            ensure!(
                rebuilt_receipt["text_config"]["analyzers"][0]["tokenizer"] == "jieba"
                    && rebuilt_receipt["built_shards"].as_u64().unwrap_or(0) > 0,
                "the rebuild must replace the stale receipt with the current config: {rebuilt_receipt}"
            );

            h.lake.batch_execute("DROP TABLE text_queue_worker").await?;
            Ok(())
        })
    })
    .await
}

/// Automatic text maintenance is deferred-only. Reconcile selects tables whose
/// `index_maintenance` is absent (default) or `deferred`; `off` is the only
/// opt-out. The datafusion auto catch-up helper must honor the same opt-out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_queue_worker_selects_default_and_deferred_but_not_off() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            for (table, mode) in [
                ("text_sel_default", None),
                ("text_sel_deferred", Some("deferred")),
                ("text_sel_off", Some("off")),
            ] {
                let maintenance = mode
                    .map(|mode| format!(", index_maintenance = '{mode}'"))
                    .unwrap_or_default();
                h.lake
                    .batch_execute(&format!(
                        "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, body TEXT) \
                         WITH (text_index_columns = '[{{\"column\":\"body\"}}]'{maintenance})"
                    ))
                    .await
                    .with_context(|| format!("create {table}"))?;
                h.lake
                    .batch_execute(&format!(
                        "INSERT INTO {table} VALUES \
                         (1, 'apple pie'), (2, 'banana bread')"
                    ))
                    .await
                    .with_context(|| format!("insert {table}"))?;
            }

            let target = text_target("body")?;
            let table_id = |table: &'static str| async move {
                let info = h
                    .meta()
                    .get_table_info_by_table_name(table, &h.lake_namespace)
                    .await?
                    .with_context(|| format!("table info for {table}"))?;
                Ok::<_, anyhow::Error>(info.table_id)
            };

            for table in ["text_sel_default", "text_sel_deferred"] {
                let id = table_id(table).await?;
                let built = h.run_text_index_worker(table).await?;
                ensure!(
                    built > 0,
                    "{table}: reconcile must pick up and build the deferred target, built {built}"
                );
                let partitions = h.meta().get_all_partition_info(&id).await?;
                ensure!(!partitions.is_empty(), "{table}: expected partitions");
                for partition in &partitions {
                    let status = h
                        .meta()
                        .text_maintenance_status(
                            &id,
                            &partition.partition_desc,
                            &target,
                        )
                        .await?
                        .context("selected text target after build")?;
                    ensure!(
                        status.state == TextMaintenanceState::Idle
                            && status.completed_source_version == partition.version,
                        "{table}: selected target must complete cleanly: {status:?}"
                    );
                }
                let artifacts = h
                    .table_file_bytes(table)
                    .await?
                    .into_keys()
                    .filter(|path| path.contains(IndexKind::Text.directory()))
                    .collect::<Vec<_>>();
                ensure!(
                    !artifacts.is_empty(),
                    "{table}: worker must publish text index artifacts"
                );
            }

            // `off` is excluded from reconcile and from automatic catch-up.
            let off_id = table_id("text_sel_off").await?;
            let built = h.run_text_index_worker("text_sel_off").await?;
            ensure!(
                built == 0,
                "off table must not be built by the worker, built {built}"
            );
            ensure!(
                scalar_i64(
                    h,
                    "select count(*) from public.text_maintenance_queue where table_id = $1",
                    &off_id,
                )
                .await?
                    == 0,
                "off table must never be enqueued for automatic maintenance"
            );
            for partition in h.meta().get_all_partition_info(&off_id).await? {
                ensure!(
                    h.meta()
                        .text_maintenance_status(
                            &off_id,
                            &partition.partition_desc,
                            &target,
                        )
                        .await?
                        .is_none(),
                    "off table must not have a text maintenance target row"
                );
            }
            let off_artifacts = || async {
                Ok::<_, anyhow::Error>(
                    h.table_file_bytes("text_sel_off")
                        .await?
                        .into_keys()
                        .filter(|path| {
                            path.contains(IndexKind::Text.directory())
                        })
                        .collect::<Vec<_>>(),
                )
            };
            ensure!(
                off_artifacts().await?.is_empty(),
                "off table must not gain text index artifacts from automatic maintenance"
            );
            let exact = h
                .lake
                .query(
                    "SELECT id FROM text_sel_off WHERE text_match(body, 'apple') \
                     ORDER BY id",
                    &[],
                )
                .await?;
            ensure!(
                exact
                    .iter()
                    .map(|row| row.get::<_, i64>(0))
                    .collect::<Vec<_>>()
                    == vec![1],
                "off table must answer through the exact scan"
            );
            let relevance = h
                .lake
                .query(
                    "SELECT id FROM text_sel_off WHERE text_match(body, 'apple') \
                     ORDER BY text_score(body, 'apple') DESC LIMIT 10",
                    &[],
                )
                .await?;
            ensure!(
                relevance
                    .iter()
                    .map(|row| row.get::<_, i64>(0))
                    .collect::<Vec<_>>()
                    == vec![1],
                "off table must answer the relevance route by exact fallback"
            );

            let off_info = h
                .meta()
                .get_table_info_by_table_name("text_sel_off", &h.lake_namespace)
                .await?
                .context("off table info")?;
            let auto_built = lakesoul_datafusion::index_maintenance::build_pending_indices_for_table(
                h.meta().clone(),
                off_info,
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                auto_built == 0,
                "datafusion auto catch-up must honor off, built {auto_built}"
            );
            ensure!(
                off_artifacts().await?.is_empty(),
                "off table must not gain text index artifacts from auto catch-up"
            );

            for table in ["text_sel_default", "text_sel_deferred", "text_sel_off"] {
                h.lake
                    .batch_execute(&format!("DROP TABLE {table}"))
                    .await?;
            }
            eprintln!(
                "PASS case=text-worker-selection default=built deferred=built \
                 off=skipped auto-fallback=0"
            );
            Ok(())
        })
    })
    .await
}
