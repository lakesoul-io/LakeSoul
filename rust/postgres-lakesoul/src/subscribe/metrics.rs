// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Replication lag sampling for PostgreSQL and MySQL subscriptions.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mysql_async::Pool;
use mysql_async::prelude::*;
use rootcause::report;
use tokio::task::JoinHandle;
use tokio_postgres::NoTls;

use super::mysql::catalog::master_status;
use super::ordinary_url;
use super::source::parse_lsn;
use super::state::SubscriptionMetadata;
use crate::Result;

const STATUS_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Process-local counters shared with the PostgreSQL status reporter.
#[derive(Debug)]
pub(crate) struct PgStatusMetrics {
    processed_lsn: AtomicU64,
}

impl PgStatusMetrics {
    pub(crate) fn new(processed_lsn: u64) -> Self {
        Self {
            processed_lsn: AtomicU64::new(processed_lsn),
        }
    }

    pub(crate) fn set_processed_lsn(&self, lsn: u64) {
        self.processed_lsn.store(lsn, Ordering::Relaxed);
    }

    pub(crate) fn processed_lsn(&self) -> u64 {
        self.processed_lsn.load(Ordering::Relaxed)
    }
}

/// Process-local state shared with the MySQL status reporter.
#[derive(Debug, Default)]
pub(crate) struct MySqlStatusMetrics {
    processed: Mutex<(String, u32)>,
}

impl MySqlStatusMetrics {
    pub(crate) fn new(binlog_file: String, binlog_pos: u32) -> Self {
        Self {
            processed: Mutex::new((binlog_file, binlog_pos)),
        }
    }

    pub(crate) fn set_processed(&self, binlog_file: String, binlog_pos: u32) {
        if let Ok(mut processed) = self.processed.lock() {
            *processed = (binlog_file, binlog_pos);
        }
    }

    fn processed(&self) -> (String, u32) {
        self.processed
            .lock()
            .map(|processed| processed.clone())
            .unwrap_or_default()
    }
}

/// Aborts the status sampling task when the subscriber stops.
pub(crate) struct StatusReporter {
    handle: JoinHandle<()>,
}

impl Drop for StatusReporter {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub(crate) fn spawn_pg_status_reporter(
    source_url: String,
    subscription_id: String,
    metadata: SubscriptionMetadata,
    metrics: Arc<PgStatusMetrics>,
) -> StatusReporter {
    let handle = tokio::spawn(async move {
        let mut client: Option<(tokio_postgres::Client, JoinHandle<()>)> = None;
        let mut ticker = tokio::time::interval(STATUS_SAMPLE_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if client.is_none() {
                match tokio_postgres::connect(&ordinary_url(&source_url), NoTls).await {
                    Ok((connected, connection)) => {
                        let connection = tokio::spawn(async move {
                            let _ = connection.await;
                        });
                        client = Some((connected, connection));
                    }
                    Err(error) => {
                        tracing::warn!(%error, "connect source for subscription lag sampling failed");
                        continue;
                    }
                }
            }
            let Some((source, _)) = client.as_ref() else {
                continue;
            };
            let result = source
                .query_one("select pg_current_wal_flush_lsn()::text", &[])
                .await;
            match result {
                Ok(row) => {
                    let position: String = row.get(0);
                    let source_lsn = match parse_lsn(&position) {
                        Ok(lsn) => lsn,
                        Err(error) => {
                            tracing::warn!(%error, %position, "parse source WAL LSN failed");
                            continue;
                        }
                    };
                    let lag = source_lsn.saturating_sub(metrics.processed_lsn());
                    let lag_bytes = i64::try_from(lag).unwrap_or(i64::MAX);
                    if let Err(error) = metadata
                        .update_source_metrics(
                            &subscription_id,
                            Some(&position),
                            now_ms(),
                            Some(lag_bytes),
                        )
                        .await
                    {
                        tracing::warn!(%error, "record PostgreSQL subscription lag failed");
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "sample source WAL position failed");
                    if let Some((_, connection)) = client.take() {
                        connection.abort();
                    }
                }
            }
        }
    });
    StatusReporter { handle }
}

pub(crate) fn spawn_mysql_status_reporter(
    pool: Pool,
    subscription_id: String,
    metadata: SubscriptionMetadata,
    metrics: Arc<MySqlStatusMetrics>,
) -> StatusReporter {
    let handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(STATUS_SAMPLE_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let mut conn = match pool.get_conn().await {
                Ok(conn) => conn,
                Err(error) => {
                    tracing::warn!(%error, "connect source for MySQL subscription lag sampling failed");
                    continue;
                }
            };
            let status = match master_status(&mut conn).await {
                Ok(status) => status,
                Err(error) => {
                    tracing::warn!(%error, "sample source MySQL binary log position failed");
                    continue;
                }
            };
            let (processed_file, processed_pos) = metrics.processed();
            let lag = mysql_lag_bytes(&mut conn, &processed_file, processed_pos, &status)
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "compute MySQL subscription lag failed");
                    None
                });
            let position = format!("{}:{}", status.binlog_file, status.binlog_pos);
            if let Err(error) = metadata
                .update_source_metrics(
                    &subscription_id,
                    Some(&position),
                    now_ms(),
                    lag.map(|bytes| i64::try_from(bytes).unwrap_or(i64::MAX)),
                )
                .await
            {
                tracing::warn!(%error, "record MySQL subscription lag failed");
            }
        }
    });
    StatusReporter { handle }
}

async fn mysql_lag_bytes(
    conn: &mut mysql_async::Conn,
    processed_file: &str,
    processed_pos: u32,
    source: &super::mysql::catalog::MySqlServerStatus,
) -> Result<Option<u64>> {
    if processed_file.is_empty() {
        return Ok(None);
    }
    if processed_file == source.binlog_file {
        return Ok(Some(u64::from(
            source.binlog_pos.saturating_sub(processed_pos),
        )));
    }
    let rows: Vec<mysql_async::Row> = conn
        .query("SHOW BINARY LOGS")
        .await
        .map_err(|error| report!("list MySQL binary logs: {error}"))?;
    let files: Vec<(String, u64)> = rows
        .iter()
        .map(|row| {
            (
                row.get::<String, _>(0).unwrap_or_default(),
                row.get::<u64, _>(1).unwrap_or(0),
            )
        })
        .collect();
    let Some(processed_index) = files.iter().position(|(file, _)| file == processed_file)
    else {
        return Ok(None);
    };
    let Some(source_index) = files
        .iter()
        .position(|(file, _)| file == &source.binlog_file)
    else {
        return Ok(None);
    };
    if processed_index > source_index {
        return Ok(None);
    }
    let mut lag = 0u64;
    for (index, (_, size)) in files
        .iter()
        .enumerate()
        .take(source_index + 1)
        .skip(processed_index)
    {
        if index == processed_index {
            lag = lag.saturating_add(size.saturating_sub(u64::from(processed_pos)));
        } else if index == source_index {
            lag = lag.saturating_add(u64::from(source.binlog_pos));
        } else {
            lag = lag.saturating_add(*size);
        }
    }
    Ok(Some(lag))
}
