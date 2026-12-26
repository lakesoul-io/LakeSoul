// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Throttled snapshot progress reporting for PostgreSQL and MySQL snapshots.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::state::SubscriptionMetadata;

const SNAPSHOT_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
pub(crate) struct SnapshotCounters {
    rows: AtomicU64,
    bytes: AtomicU64,
}

impl SnapshotCounters {
    pub(crate) fn add(&self, rows: u64, bytes: u64) {
        if rows != 0 {
            self.rows.fetch_add(rows, Ordering::Relaxed);
        }
        if bytes != 0 {
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// A background task that periodically writes in-memory snapshot counters to
/// `subscription.tables`. Reporting failures are logged and never fail the
/// snapshot itself.
pub(crate) struct SnapshotProgress {
    counters: Arc<SnapshotCounters>,
    stop_tx: watch::Sender<bool>,
    handle: Option<JoinHandle<()>>,
}

impl SnapshotProgress {
    pub(crate) fn start(
        metadata: SubscriptionMetadata,
        subscription_id: String,
        source_schema: String,
        source_table: String,
    ) -> Self {
        let counters = Arc::new(SnapshotCounters::default());
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task_counters = Arc::clone(&counters);
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SNAPSHOT_PROGRESS_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The first tick fires immediately; skip it so an empty snapshot
            // does not issue a redundant write before copying starts.
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        report(
                            &metadata,
                            &subscription_id,
                            &source_schema,
                            &source_table,
                            &task_counters,
                        ).await;
                    }
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            report(
                                &metadata,
                                &subscription_id,
                                &source_schema,
                                &source_table,
                                &task_counters,
                            ).await;
                            break;
                        }
                    }
                }
            }
        });
        Self {
            counters,
            stop_tx,
            handle: Some(handle),
        }
    }

    pub(crate) fn counters(&self) -> Arc<SnapshotCounters> {
        Arc::clone(&self.counters)
    }

    /// Stop the reporter and wait for its final progress write.
    pub(crate) async fn finish(mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for SnapshotProgress {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn report(
    metadata: &SubscriptionMetadata,
    subscription_id: &str,
    source_schema: &str,
    source_table: &str,
    counters: &SnapshotCounters,
) {
    if let Err(error) = metadata
        .update_snapshot_progress(
            subscription_id,
            source_schema,
            source_table,
            counters.rows(),
            counters.bytes(),
        )
        .await
    {
        tracing::warn!(
            %error,
            subscription = subscription_id,
            source_schema,
            source_table,
            "failed to report snapshot progress"
        );
    }
}
