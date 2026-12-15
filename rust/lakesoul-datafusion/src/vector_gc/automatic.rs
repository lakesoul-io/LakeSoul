// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Optional background actor for committed vector-object retirement intents.
//! This actor never invokes the manual prefix-lock/object-I/O callback.

use super::*;
use lakesoul_metadata::index_catalog::VectorGcAdmission;
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct AutomaticVectorGcConfig {
    pub interval: Duration,
    pub max_shards_per_pass: usize,
    pub max_objects_per_shard: usize,
    pub object_io_timeout: Duration,
    pub delete_lease: Duration,
}

impl Default for AutomaticVectorGcConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            max_shards_per_pass: 1,
            max_objects_per_shard: 8,
            object_io_timeout: Duration::from_secs(2),
            delete_lease: Duration::from_secs(30),
        }
    }
}

impl AutomaticVectorGcConfig {
    pub fn validate(&self) -> crate::Result<()> {
        if !(Duration::from_millis(100)..=Duration::from_secs(3600))
            .contains(&self.interval)
            || !(1..=4).contains(&self.max_shards_per_pass)
            || !(1..=64).contains(&self.max_objects_per_shard)
            || !(Duration::from_millis(10)..=Duration::from_secs(30))
                .contains(&self.object_io_timeout)
            || self.delete_lease > Duration::from_secs(300)
        {
            bail!("invalid automatic vector-object GC budget");
        }
        let required = self
            .object_io_timeout
            .checked_mul(self.max_objects_per_shard as u32)
            .and_then(|duration| duration.checked_add(Duration::from_secs(5)))
            .ok_or_else(|| {
                rootcause::report!("automatic vector GC time budget overflows")
            })?;
        if self.delete_lease < required {
            bail!(
                "automatic vector GC delete lease is shorter than its bounded I/O window"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct AutomaticVectorGcReport {
    pub passes: u64,
    pub shards_visited: usize,
    pub shards_deferred: usize,
    pub objects_retired: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    pub objects_already_absent: u64,
    pub bytes_confirmed_removed: u64,
    pub objects_failed: usize,
    pub objects_deferred: usize,
    pub metadata_failures: usize,
}

impl AutomaticVectorGcReport {
    pub fn add(&mut self, other: &Self) {
        self.passes = self.passes.saturating_add(other.passes);
        self.shards_visited = self.shards_visited.saturating_add(other.shards_visited);
        self.shards_deferred = self.shards_deferred.saturating_add(other.shards_deferred);
        self.objects_retired = self.objects_retired.saturating_add(other.objects_retired);
        self.objects_deleted = self.objects_deleted.saturating_add(other.objects_deleted);
        self.bytes_deleted = self.bytes_deleted.saturating_add(other.bytes_deleted);
        self.objects_already_absent = self
            .objects_already_absent
            .saturating_add(other.objects_already_absent);
        self.bytes_confirmed_removed = self
            .bytes_confirmed_removed
            .saturating_add(other.bytes_confirmed_removed);
        self.objects_failed = self.objects_failed.saturating_add(other.objects_failed);
        self.objects_deferred =
            self.objects_deferred.saturating_add(other.objects_deferred);
        self.metadata_failures = self
            .metadata_failures
            .saturating_add(other.metadata_failures);
    }
}

/// One bounded pass, independent of DATA writes or maintenance queue activity.
/// An installation/admission failure defers the shard; only committed exact
/// intents reach the lock-free object-store deletion engine.
pub async fn automatic_vector_gc_once(
    client: MetaDataClientRef,
    table_id: Option<&str>,
    options: &HashMap<String, String>,
    cursor: &mut VectorGcCursor,
    policy: &AutomaticVectorGcConfig,
) -> crate::Result<AutomaticVectorGcReport> {
    policy.validate()?;
    if table_id.is_some_and(|id| id.trim().is_empty())
        || cursor
            .table_id
            .as_deref()
            .is_some_and(|old| Some(old) != table_id)
    {
        bail!("automatic vector GC requires one consistent table scope");
    }
    cursor.table_id = table_id.map(str::to_owned);
    let targets = collect_gc_targets(&client, table_id).await?;
    let mut report = AutomaticVectorGcReport {
        passes: 1,
        ..Default::default()
    };
    if targets.is_empty() {
        return Ok(report);
    }
    let start = cursor
        .shard_cursor
        .as_ref()
        .map(|last| {
            targets.partition_point(|target| target.prefix.as_str() <= last.as_str())
                % targets.len()
        })
        .unwrap_or(0);
    let catalog = client.vector_index_catalog();
    for offset in 0..policy.max_shards_per_pass.min(targets.len()) {
        let target = &targets[(start + offset) % targets.len()];
        report.shards_visited += 1;
        validate_table_store_authority(&target.table_path, options)?;
        let admitted = catalog
            .retire_vector_objects(
                &target.prefix,
                &VectorGcAdmission {
                    table_id: &target.table_id,
                    table_path: &target.table_path,
                    table_properties: &target.properties,
                    column: &target.column,
                    index_epoch: target.index_epoch,
                },
                Duration::from_secs(target.grace_seconds),
                target.keep_generations,
                policy.max_objects_per_shard,
                policy.delete_lease,
            )
            .await?;
        cursor.shard_cursor = Some(target.prefix.clone());
        let Some(batch) = admitted else {
            report.shards_deferred += 1;
            continue;
        };
        report.objects_retired += batch.objects_retired;
        if batch.claimed.is_empty() {
            continue;
        }
        let mut store_options = options.clone();
        let canonical = canonical_source_path(&target.table_path)?;
        if let Some(rest) = canonical.strip_prefix("s3://") {
            store_options
                .entry("fs.s3a.bucket".to_owned())
                .or_insert_with(|| rest.split('/').next().unwrap_or_default().to_owned());
        }
        let store =
            crate::index::store::store_for_files(&target.table_path, &store_options)?;
        // retire_vector_objects has committed and dropped its connection/locks.
        // In-flight deletion can be cancelled/retried because names stay fenced.
        let deleted = crate::vector_gc_engine::delete_retired_vector_batch(
            &store,
            &catalog,
            &batch.claimed,
            Duration::from_secs(target.grace_seconds),
            policy.object_io_timeout,
        )
        .await?;
        report.objects_deleted = report
            .objects_deleted
            .saturating_add(deleted.objects_deleted);
        report.bytes_deleted = report.bytes_deleted.saturating_add(deleted.bytes_deleted);
        report.objects_already_absent = report
            .objects_already_absent
            .saturating_add(deleted.objects_already_absent);
        report.bytes_confirmed_removed = report
            .bytes_confirmed_removed
            .saturating_add(deleted.bytes_confirmed_removed);
        report.objects_failed += deleted.objects_failed;
        report.objects_deferred += deleted.objects_deferred;
    }
    Ok(report)
}

/// Run the collector in its own bounded actor. New writes are not its timer;
/// it keeps progressing after the writer stops. Shutdown may leave committed
/// claims to replay after their lease expires, never a reusable object name.
pub async fn run_automatic_vector_gc(
    client: MetaDataClientRef,
    table_id: String,
    options: HashMap<String, String>,
    policy: AutomaticVectorGcConfig,
    mut shutdown: watch::Receiver<bool>,
) -> crate::Result<AutomaticVectorGcReport> {
    policy.validate()?;
    if table_id.trim().is_empty() {
        bail!("automatic vector GC requires a table id");
    }
    let mut total = AutomaticVectorGcReport::default();
    let mut cursor = VectorGcCursor {
        table_id: Some(table_id.clone()),
        ..Default::default()
    };
    loop {
        if *shutdown.borrow() {
            return Ok(total);
        }
        let pass = tokio::select! {
            result = automatic_vector_gc_once(client.clone(), Some(&table_id), &options, &mut cursor, &policy) => result,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { return Ok(total); }
                continue;
            }
        };
        match pass {
            Ok(report) => {
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                    println!(
                        "VECTOR_OBJECT_GC_PASS retired={} deleted={} absent={} failed={} deferred={} bytes={}",
                        report.objects_retired,
                        report.objects_deleted,
                        report.objects_already_absent,
                        report.objects_failed,
                        report.shards_deferred + report.objects_deferred,
                        report.bytes_confirmed_removed
                    );
                }
                total.add(&report);
            }
            Err(error) => {
                total.metadata_failures += 1;
                tracing::warn!(%error, "automatic vector GC deferred a pass; durable intents remain protected");
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(policy.interval) => {},
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { return Ok(total); }
            }
        }
    }
}
