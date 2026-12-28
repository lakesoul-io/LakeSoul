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
    TEXT_INDEX_EPOCH, TextMaintenanceRequest, TextMaintenanceState, text_target,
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

            // The stale receipt keys remain in the progress map. A second
            // reconcile pass must select the newest receipt only and must not
            // enqueue another rebuild forever.
            let second_pass = postgres_lakesoul::run_text_index_maintenance_once(
                h.meta().clone(),
                Default::default(),
                "queue-worker".to_string(),
                Some(table_id.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                second_pass == 0,
                "a completed configuration rebuild must not enqueue again: {second_pass}"
            );
            let stable = h
                .meta()
                .text_maintenance_status(
                    &table_id,
                    &after[0].partition_desc,
                    &target,
                )
                .await?
                .context("text target row after second reconcile")?;
            ensure!(
                stable.state == TextMaintenanceState::Idle
                    && stable.attempts == 0
                    && stable.completed_source_version == after[0].version
                    && stable.last_error.is_none(),
                "second reconcile must leave the rebuilt target idle: {stable:?}"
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

/// A target queued before the operator switches a table to `off` must not be
/// claimed, built, or completed by the worker.  Disabling maintenance is the
/// operator escape hatch even when work is already durably enqueued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_queue_worker_ignores_targets_enqueued_before_off() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            let table = "text_queue_off_after_enqueue";
            h.lake
                .batch_execute(
                    "CREATE TABLE text_queue_off_after_enqueue (\
                       id BIGINT NOT NULL PRIMARY KEY, body TEXT)\
                     WITH (text_index_columns = '[{\"column\":\"body\"}]',\
                           index_maintenance = 'deferred')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO text_queue_off_after_enqueue VALUES \
                       (1, 'apple pie'), (2, 'banana bread')",
                )
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(table, &h.lake_namespace)
                .await?
                .context("deferred table info")?;
            let partitions = h.meta().get_all_partition_info(&info.table_id).await?;
            ensure!(!partitions.is_empty(), "table should have partitions");
            for partition in &partitions {
                h.meta()
                    .ensure_text_maintenance(
                        &TextMaintenanceRequest::new(
                            &info.table_id,
                            &partition.partition_desc,
                            "body",
                            partition.version,
                            TEXT_INDEX_EPOCH,
                            0,
                        )
                        .map_err(|error| anyhow::anyhow!("{error}"))?,
                    )
                    .await
                    .map_err(|error| anyhow::anyhow!("{error}"))?;
            }
            let target = text_target("body")?;
            let queued = scalar_i64(
                h,
                "select count(*) from public.text_maintenance_queue where table_id = $1",
                &info.table_id,
            )
            .await?;
            ensure!(
                queued == partitions.len() as i64,
                "the target rows must be queued before switching off: {queued}"
            );

            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                let changed = guard
                    .execute(
                        "update public.table_info \
                         set properties = properties::jsonb || '{\"index_maintenance\":\"off\"}'::jsonb \
                         where table_id = $1",
                        QueryType::RW,
                        &[&info.table_id],
                    )
                    .await?;
                ensure!(changed == 1, "the table must switch to off");
            }

            let built = h.run_text_index_worker(table).await?;
            ensure!(
                built == 0,
                "an off table must not claim or build queued targets, built {built}"
            );
            ensure!(
                scalar_i64(
                    h,
                    "select count(*) from public.text_maintenance_queue where table_id = $1",
                    &info.table_id,
                )
                .await?
                    == queued,
                "switching off must leave the queued rows untouched"
            );
            for partition in &partitions {
                let status = h
                    .meta()
                    .text_maintenance_status(
                        &info.table_id,
                        &partition.partition_desc,
                        &target,
                    )
                    .await?
                    .context("queued target after off")?;
                ensure!(
                    status.state == TextMaintenanceState::Pending
                        && status.completed_source_version == -1,
                    "queued targets must not run or complete while off: {status:?}"
                );
            }
            let artifacts: Vec<_> = h
                .table_file_bytes(table)
                .await?
                .into_keys()
                .filter(|path| path.contains(IndexKind::Text.directory()))
                .collect();
            ensure!(
                artifacts.is_empty(),
                "an off table must not gain text artifacts from queued work: {artifacts:?}"
            );

            h.lake.batch_execute("DROP TABLE text_queue_off_after_enqueue").await?;
            Ok(())
        })
    })
    .await
}

/// Early failures before a build starts must release the lease through the
/// backoff path instead of leaving the claimed row `running` until TTL expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_queue_worker_records_early_claim_errors_as_backoff() -> Result<()> {
    support::run_exclusive_suite(|h| {
        Box::pin(async move {
            let table = "text_queue_early_error";
            h.lake
                .batch_execute(
                    "CREATE TABLE text_queue_early_error (\
                       id BIGINT NOT NULL PRIMARY KEY, body TEXT)\
                     WITH (text_index_columns = '[{\"column\":\"body\"}]',\
                           index_maintenance = 'deferred')",
                )
                .await?;
            h.lake
                .batch_execute(
                    "INSERT INTO text_queue_early_error VALUES (1, 'apple pie')",
                )
                .await?;
            let info = h
                .meta()
                .get_table_info_by_table_name(table, &h.lake_namespace)
                .await?
                .context("early-error table info")?;
            let partitions = h.meta().get_all_partition_info(&info.table_id).await?;
            let partition = partitions.first().context("table should have a partition")?;
            h.meta()
                .ensure_text_maintenance(
                    &TextMaintenanceRequest::new(
                        &info.table_id,
                        &partition.partition_desc,
                        "body",
                        partition.version,
                        TEXT_INDEX_EPOCH,
                        0,
                    )
                    .map_err(|error| anyhow::anyhow!("{error}"))?,
                )
                .await
                .map_err(|error| anyhow::anyhow!("{error}"))?;

            // Replace the queued target with one that passes the table check
            // constraint but fails `claim.column()` validation, and stop
            // reconciliation from adding a valid replacement target for this
            // table.  The queued invalid row is then the only claim.
            let invalid_target = format!("text:{}", "x".repeat(5000));
            {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                let changed = guard
                    .execute(
                        "update public.text_maintenance_queue \
                         set target = $2 \
                         where table_id = $1 and target = 'text:body'",
                        QueryType::RW,
                        &[&info.table_id, &invalid_target],
                    )
                    .await?;
                ensure!(changed == 1, "the invalid target must be queued");
                guard
                    .execute(
                        "update public.table_info \
                         set properties = properties::jsonb - 'text_index_columns' \
                         where table_id = $1",
                        QueryType::RW,
                        &[&info.table_id],
                    )
                    .await?;
            }

            let built = h.run_text_index_worker(table).await?;
            ensure!(built == 0, "the invalid claim must build nothing: {built}");
            let diagnostic = {
                let pool = h.meta().pooled_client();
                let guard = pool.lock().await;
                let row = guard
                    .query_opt(
                        "select state, attempts, completed_source_version, \
                                lease_owner, last_error \
                         from public.text_maintenance_queue \
                         where table_id = $1 and partition_desc = $2 and target = $3",
                        QueryType::RO,
                        &[
                            &info.table_id,
                            &partition.partition_desc,
                            &invalid_target,
                        ],
                    )
                    .await?
                    .context("invalid target row must survive for diagnostics")?;
                (
                    row.get::<_, String>(0),
                    row.get::<_, i32>(1),
                    row.get::<_, i32>(2),
                    row.get::<_, Option<String>>(3),
                    row.get::<_, Option<String>>(4),
                )
            };
            ensure!(
                diagnostic.0 == "backoff"
                    && diagnostic.1 == 1
                    && diagnostic.2 == -1
                    && diagnostic.3.is_none()
                    && diagnostic
                        .4
                        .as_deref()
                        .is_some_and(|error| error.contains("4096 bytes")),
                "an early claim error must be recorded as backoff with diagnostics: {diagnostic:?}"
            );
            h.lake
                .batch_execute("DROP TABLE text_queue_early_error")
                .await?;
            Ok(())
        })
    })
    .await
}
