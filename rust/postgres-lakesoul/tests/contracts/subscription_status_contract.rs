// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Subscription status SQL functions against the real endpoint.

use crate::support;

use anyhow::{Result, ensure};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_status_contract() -> Result<()> {
    support::run_suite(|h| {
        Box::pin(async move {
            let subscription = format!("status_contract_{}", std::process::id());
            h.reference
                .execute(
                    "INSERT INTO subscription.subscriptions \
                     (subscription_id, slot_name, publication, source_url, state, \
                      source_kind, enabled, created_at, updated_at) \
                     VALUES ($1, $1, 'pub', \
                             'postgresql://user:secret@source.internal:5432/app', \
                             'streaming', 'postgres', true, 0, 0)",
                    &[&subscription],
                )
                .await?;
            h.reference
                .execute(
                    "INSERT INTO subscription.tables \
                     (subscription_id, source_schema, source_table, source_relation_oid, \
                      target_namespace, target_table, target_table_id, primary_key, \
                      data_lsn, state, snapshot_state, snapshot_mode, \
                      snapshot_rows_done, snapshot_rows_estimated, \
                      snapshot_bytes_done, snapshot_bytes_estimated, \
                      snapshot_started_at, created_at, updated_at) \
                     VALUES ($1, 'public', 'src', 1, $2, 'dst', 'table_id', 'id', \
                             256, 'streaming', 'copying', 'managed', \
                             25, 100, 0, 0, 1000, 0, 0)",
                    &[&subscription, &h.lake_namespace],
                )
                .await?;
            h.reference
                .execute(
                    "INSERT INTO subscription.progress \
                     (subscription_id, processed_lsn, updated_at, source_position, \
                      source_position_sampled_at, lag_bytes, last_commit_at, \
                      last_applied_at) \
                     VALUES ($1, 256, 2000, '0/100', 2000, 128, 1000, 3500)",
                    &[&subscription],
                )
                .await?;

            let result = async {
                let row = h
                    .lake
                    .query_one(
                        "SELECT subscription_id, state, snapshot_state, \
                                snapshot_complete, snapshot_percent, \
                                snapshot_rows_done, snapshot_rows_estimated, \
                                snapshot_tables_done, snapshot_tables_total, \
                                processed_position, source_position, lag_bytes, \
                                lag_seconds, source_url \
                         FROM lakesoul_subscriptions() \
                         WHERE subscription_id = $1",
                        &[&subscription],
                    )
                    .await?;
                let id: String = row.get(0);
                ensure!(id == subscription);
                let state: String = row.get(1);
                ensure!(state == "streaming");
                let snapshot_state: String = row.get(2);
                ensure!(snapshot_state == "copying");
                let complete: bool = row.get(3);
                ensure!(!complete);
                let percent: Option<f64> = row.get(4);
                ensure!(percent == Some(25.0), "percent={percent:?}");
                let rows_done: i64 = row.get(5);
                let rows_estimated: Option<i64> = row.get(6);
                ensure!(rows_done == 25);
                ensure!(rows_estimated == Some(100));
                let tables_done: i64 = row.get(7);
                let tables_total: i64 = row.get(8);
                ensure!(tables_done == 0 && tables_total == 1);
                let processed: Option<String> = row.get(9);
                ensure!(processed.as_deref() == Some("0/100"));
                let source: Option<String> = row.get(10);
                ensure!(source.as_deref() == Some("0/100"));
                let lag_bytes: Option<i64> = row.get(11);
                ensure!(lag_bytes == Some(128));
                let lag_seconds: Option<f64> = row.get(12);
                ensure!(lag_seconds == Some(2.5), "lag_seconds={lag_seconds:?}");
                let source_url: String = row.get(13);
                ensure!(
                    source_url == "postgresql://source.internal:5432/app",
                    "source_url={source_url}"
                );

                let table = h
                    .lake
                    .query_one(
                        "SELECT snapshot_percent, data_position, lag_bytes \
                         FROM lakesoul_subscription_tables() \
                         WHERE subscription_id = $1",
                        &[&subscription],
                    )
                    .await?;
                let percent: Option<f64> = table.get(0);
                ensure!(percent == Some(25.0));
                let position: Option<String> = table.get(1);
                ensure!(position.as_deref() == Some("0/100"));
                let lag_bytes: Option<i64> = table.get(2);
                ensure!(lag_bytes == Some(0), "table lag_bytes={lag_bytes:?}");
                Ok(())
            }
            .await;
            let _ = h
                .reference
                .execute(
                    "DELETE FROM subscription.subscriptions WHERE subscription_id = $1",
                    &[&subscription],
                )
                .await;
            result
        })
    })
    .await
}
