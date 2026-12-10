// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Verified vector upkeep from one coherent, leased source/index snapshot.
//! Publication is per shard; conflicts require a fresh invocation. This module
//! deliberately performs no consolidation, garbage collection, or epoch bumps.

use std::collections::{BTreeMap, HashMap, HashSet};

use lakesoul_common::IndexKind;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_io::vector::builder::VectorShardIndexBuilder;
use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, IndexSourcePublication, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    INDEX_SOURCE_PROTOCOL_VERSION, IndexSourceCapture, IndexSourceSnapshot,
    IndexSourceStore, canonical_source_path, source_file_bucket,
};
use lakesoul_vector::rabitq::segment::IndexHeader;
use lakesoul_vector::vector_commit::commit_vector_build_with_source;
use rootcause::{bail, report};

use crate::index::store_for_files;
use crate::vector_index::{
    VECTOR_INDEX_EPOCH_KEY, parse_vector_index_from_table_properties,
    shard_delta_ratio, validate_vector_index_configs,
};

/// Publications include metadata-only acknowledgements, counted as deltas.
/// Bootstrap and replacement generations are counted as rebuilt shards.
/// Read-only diagnostic view that combines the durable maintenance queue
/// watermarks with the physical watermarks of the current vector index shards.
///
/// `shard_limit == 0` reports the queue view only. A positive limit requires a
/// concrete `table_id`; the shard query is capped at 4096 shards and never
/// claims, leases, or mutates anything.
pub async fn vector_maintenance_stats(
    client: &MetaDataClient,
    table_id: Option<&str>,
    shard_limit: usize,
) -> crate::Result<serde_json::Value> {
    let mut stats = client.vector_maintenance_watermarks(table_id).await?;
    if shard_limit == 0 {
        return Ok(stats);
    }
    let table_id =
        table_id.ok_or_else(|| report!("shard statistics require a table id"))?;
    let snapshot = client
        .vector_batch_metadata(table_id)
        .await?
        .ok_or_else(|| report!("maintenance table '{table_id}' disappeared"))?;
    let configs =
        parse_vector_index_from_table_properties(&snapshot.table_info.properties)?;
    if configs.is_empty() {
        bail!("table '{table_id}' has no vector index");
    }
    let mut prefixes: Vec<String> = Vec::new();
    for partition in &snapshot.partitions {
        for config in &configs {
            let prefix = canonical_index_prefix(
                &snapshot.table_info.table_path,
                &partition.partition_desc,
                0,
                IndexKind::Vector,
                &config.column,
            )?;
            let directory = prefix
                .strip_suffix("/0")
                .map(|path| format!("{path}/"))
                .ok_or_else(|| report!("invalid vector shard directory"))?;
            if !prefixes.contains(&directory) {
                prefixes.push(directory);
            }
        }
    }
    stats["table_id"] = serde_json::json!(table_id);
    stats["shards"] = client
        .vector_shard_watermarks(&prefixes, shard_limit)
        .await?;
    Ok(stats)
}

/// One shard publication observed by the vector module. `covered_data_files`
/// is the exact source-proof file count of the published shard, and
/// `published_unix_ms` is the wall clock right after the catalog accepted the
/// publication. Together they let callers compute commit -> index-visible lag
/// without any extra metadata read or Native write-path change.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PublishedShard {
    pub partition: String,
    pub bucket: u32,
    pub covered_data_files: usize,
    /// Exact source version certified by this publication. Missing in older
    /// diagnostic records; never infer a version from file counts.
    #[serde(default)]
    pub source_partition_version: Option<i32>,
    pub published_unix_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifiedMaintenanceReport {
    pub published: usize,
    pub rebuilt: usize,
    pub delta: usize,
    pub noop: usize,
    /// Per-shard publication observations for freshness measurement.
    pub shards: Vec<PublishedShard>,
}

/// Durable shard pressure that decides the automatic generation-bump repack.
///
/// Per-cluster drift (segments above the budget `K`, delta/base ratio) is folded
/// by the local rewrite phase instead: a repack rewrites the whole shard and
/// starts a new generation, so it must stay a periodic operation that folds the
/// durable mutation chain, never a per-batch rewrite. Both measures are read
/// from the current commit, so the trigger is independent of dataset size and of
/// the upsert count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepackPressure {
    /// Same-generation commit versions: a proxy for accumulated objects.
    pub version: u64,
    /// Durable mutation records in the shard's patch chain.
    pub mutation_records: u32,
}

/// Whether the automatic repack trigger fires. A zero threshold disables that
/// dimension, which keeps the pre-existing behaviour available for rollback.
pub fn repack_triggered(
    pressure: RepackPressure,
    auto_repack_versions: u64,
    auto_repack_mutations: u32,
) -> bool {
    (auto_repack_versions > 0 && pressure.version > auto_repack_versions)
        || (auto_repack_mutations > 0
            && pressure.mutation_records > auto_repack_mutations)
}

/// Clusters the local rewrite phase folds into one new base segment.
///
/// This is the LIRE local-rebuild decision: a cluster that received delta
/// postings is rewritten in place (current posting + new vectors + mutation
/// state) so the query path reads one segment for it instead of an ever-growing
/// delta stack. Clusters without deltas keep their current segment untouched,
/// which is what makes the maintenance cost proportional to the changed rows
/// rather than to the shard size. Larger deltas are folded first, so a bounded
/// pass prioritizes the clusters that cost the most at query time.
pub fn local_rewrite_targets(
    stats: &[lakesoul_metadata::index_catalog::ClusterIndexStat],
) -> Vec<u32> {
    let mut targets: Vec<(usize, u32)> = stats
        .iter()
        .filter(|cluster| cluster.delta_vectors > 0)
        .map(|cluster| (cluster.delta_vectors, cluster.cluster_id))
        .collect();
    targets.sort_unstable_by(|left, right| {
        right.0.cmp(&left.0).then(left.1.cmp(&right.1))
    });
    targets.into_iter().map(|(_, cluster_id)| cluster_id).collect()
}

/// Explicit vector-only opt in. The flat scalar survives native engines' existing
/// string-valued property maps. The earlier typed object remains supported;
/// missing/invalid policy and string-encoded objects keep the legacy default.
pub fn balanced_policy_enabled(properties: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(properties) else {
        return false;
    };
    if let Some(mode) = value.get("vector_maintenance_mode") {
        return mode.as_str() == Some("balanced");
    }
    value
        .get("vector_maintenance")
        .and_then(serde_json::Value::as_object)
        .and_then(|policy| policy.get("mode"))
        .and_then(serde_json::Value::as_str)
        == Some("balanced")
}

/// How the write callback treats the vector maintenance it just queued.
enum InlineAdmission {
    /// Existing behavior: claim and build inside the write call.
    Always,
    /// Trial bound: never claim here, a worker owns the queue.
    DeferAll,
    /// Defer only while the queued work is younger than this freshness budget;
    /// once exceeded the write call claims inline so an absent worker cannot
    /// leave the index arbitrarily stale.
    LagBound(std::time::Duration),
}

fn defer_all_policy() -> Option<(Option<String>, Option<String>)> {
    let exact = std::env::var("LAKESOUL_TRIAL_VECTOR_DEFER_INLINE_TABLE").ok();
    let prefix = std::env::var("LAKESOUL_TRIAL_VECTOR_DEFER_INLINE_TABLE_PREFIX")
        .ok()
        .filter(|prefix| prefix.len() >= 8);
    (exact.is_some() || prefix.is_some()).then_some((exact, prefix))
}

fn lag_policy() -> Option<(String, std::time::Duration)> {
    let prefix =
        std::env::var("LAKESOUL_TRIAL_VECTOR_MAX_INDEX_LAG_TABLE_PREFIX").ok()?;
    let millis = std::env::var("LAKESOUL_TRIAL_VECTOR_MAX_INDEX_LAG_MS")
        .ok()?
        .parse::<u64>()
        .ok()?;
    if prefix.len() < 8 || millis == 0 {
        return None;
    }
    Some((prefix, std::time::Duration::from_millis(millis)))
}

fn deferred_since()
-> &'static std::sync::Mutex<HashMap<(String, String), std::time::Instant>> {
    static STATE: std::sync::OnceLock<
        std::sync::Mutex<HashMap<(String, String), std::time::Instant>>,
    > = std::sync::OnceLock::new();
    STATE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn clear_deferred(table_id: &str, partition: &str) -> bool {
    deferred_since()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&(table_id.to_string(), partition.to_string()))
        .is_some()
}

/// Resolves a table name only while a trial variable is set, so the default
/// path performs no extra metadata read.
async fn trial_table_name(
    pool: &lakesoul_metadata::PooledClient,
    table_id: &str,
) -> Option<String> {
    pool.query_opt(
        "select table_name from table_info where table_id=$1",
        lakesoul_metadata::QueryType::RW,
        &[&table_id],
    )
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<_, String>(0).ok())
}

/// Table property (default off): `vector_inline_admission = {"mode": "lag",
/// "max_index_lag_ms": N}` defers queued vector work inside the write call
/// while the partition window is younger than N, then claims inline.
/// `{"mode": "defer"}` defers unconditionally and is intended for trials with
/// an independent worker. Missing or invalid values keep the inline path.
fn admission_from_properties(properties: &serde_json::Value) -> InlineAdmission {
    let Some(policy) = properties
        .get("vector_inline_admission")
        .and_then(serde_json::Value::as_object)
    else {
        return InlineAdmission::Always;
    };
    match policy.get("mode").and_then(serde_json::Value::as_str) {
        Some("defer") => InlineAdmission::DeferAll,
        Some("lag") => {
            let millis = policy
                .get("max_index_lag_ms")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            if millis == 0 {
                InlineAdmission::Always
            } else {
                InlineAdmission::LagBound(std::time::Duration::from_millis(millis))
            }
        }
        _ => InlineAdmission::Always,
    }
}

/// True when the per-partition deferral window has reached `max_lag`. The
/// entry is left in place; the caller clears it once the partition is served.
fn lag_window_exceeded(
    state: &mut HashMap<(String, String), std::time::Instant>,
    key: (String, String),
    now: std::time::Instant,
    max_lag: std::time::Duration,
) -> bool {
    let first = *state.entry(key).or_insert(now);
    now.duration_since(first) >= max_lag
}

/// Chooses whether this write call claims the vector work it just queued.
/// Trial environment variables override the table property for experiments;
/// by default the property decides and unset/absent values keep the existing
/// inline path with no extra metadata read.
async fn inline_admission(
    pool: &lakesoul_metadata::PooledClient,
    table_id: &str,
    properties: &serde_json::Value,
) -> InlineAdmission {
    let defer = defer_all_policy();
    let lag = lag_policy();
    let property = admission_from_properties(properties);
    if defer.is_none() && lag.is_none() {
        return property;
    }
    let name = trial_table_name(pool, table_id).await;
    if let Some((exact, prefix)) = defer {
        if exact.as_deref() == Some(table_id)
            || name.as_deref().is_some_and(|name| {
                prefix.as_deref().is_some_and(|p| name.starts_with(p))
            })
        {
            return InlineAdmission::DeferAll;
        }
    }
    if let Some((prefix, max_lag)) = lag {
        if name
            .as_deref()
            .is_some_and(|name| name.starts_with(&prefix))
        {
            return InlineAdmission::LagBound(max_lag);
        }
    }
    property
}

/// Build complete MOR shards or proven pending suffixes and publish exact source
/// proofs. Never rebase build artifacts after a source/index publication race.
pub async fn maintain_verified_vector_indexes(
    client: &MetaDataClient,
    table_id: &str,
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
) -> crate::Result<VerifiedMaintenanceReport> {
    maintain_verified_vector_partitions_inner(
        client,
        table_id,
        primary_keys,
        object_store_options,
        None,
    )
    .await
}

/// Best-effort catch-up limited to the vector write callback's touched partitions.
/// An already-owned partition stays queued; this never waits on another builder.
pub async fn maintain_verified_vector_partitions(
    client: &MetaDataClient,
    table_id: &str,
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
    partitions: &[String],
) -> crate::Result<VerifiedMaintenanceReport> {
    maintain_verified_vector_partitions_inner(
        client,
        table_id,
        primary_keys,
        object_store_options,
        Some(partitions),
    )
    .await
}

async fn maintain_verified_vector_partitions_inner(
    client: &MetaDataClient,
    table_id: &str,
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
    wanted: Option<&[String]>,
) -> crate::Result<VerifiedMaintenanceReport> {
    use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
    use std::time::Duration;
    ensure_worker_index_available(client, table_id).await?;
    let pool = client.pooled_client().lock().await.clone();
    let properties: serde_json::Value = pool
        .query_opt(
            "select properties from table_info where table_id=$1",
            lakesoul_metadata::QueryType::RW,
            &[&table_id],
        )
        .await?
        .ok_or_else(|| report!("vector maintenance table disappeared"))?
        .try_get(0)?;
    reject_unsupported_visibility(&properties)?;
    let epoch = source_index_epoch(&properties)?;
    let partitions = pool.query("select distinct on(partition_desc) partition_desc,version from partition_info where table_id=$1 order by partition_desc,version desc", lakesoul_metadata::QueryType::RW, &[&table_id]).await?;
    let mut report = VerifiedMaintenanceReport::default();
    let owner = format!("inline-vector-{}", uuid::Uuid::new_v4().simple());
    for partition in partitions {
        let part: String = partition.try_get(0)?;
        if wanted.is_some_and(|partitions| !partitions.contains(&part)) {
            continue;
        }
        let version: i32 = partition.try_get(1)?;
        client
            .enqueue_maintenance(&MaintenanceRequest::new(
                table_id,
                &part,
                version,
                epoch,
                MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE,
                0,
            )?)
            .await?;
        // Trial-only admission for measuring the upsert critical path.
        // Unset by default, so the existing inline path is unchanged.
        let admission = inline_admission(&pool, table_id, &properties).await;
        let lag_bound = matches!(admission, InlineAdmission::LagBound(_));
        match admission {
            InlineAdmission::Always => {}
            InlineAdmission::DeferAll => {
                report.noop += 1;
                continue;
            }
            InlineAdmission::LagBound(max_lag) => {
                let key = (table_id.to_string(), part.clone());
                let exceeded = {
                    let mut state = deferred_since()
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    lag_window_exceeded(
                        &mut state,
                        key,
                        std::time::Instant::now(),
                        max_lag,
                    )
                };
                if !exceeded {
                    report.noop += 1;
                    continue;
                }
                // Freshness budget exhausted: claim inline below and restart
                // the window once this partition is served.
                clear_deferred(table_id, &part);
            }
        }
        let Some(claim) = client
            .claim_maintenance_actions_for_partition(
                &owner,
                table_id,
                &part,
                Duration::from_secs(120),
                MaintenanceActions::INDEX_CATCHUP,
            )
            .await?
        else {
            // Another vector worker may own the row, or may already have served
            // it between enqueue and claim. Do not poll an idle row for five
            // seconds; exact query proof checks decide whether the index is ready.
            if lag_bound {
                clear_deferred(table_id, &part);
            }
            tracing::debug!(table_id, partition = %part, "vector catch-up left to the independent worker");
            report.noop += 1;
            continue;
        };
        if lag_bound {
            clear_deferred(table_id, &part);
        }
        if !client.prune_vector_maintenance_progress(&claim, 32).await? {
            bail!("inline maintenance claim expired before build");
        }
        let heartbeat = async {
            loop {
                tokio::time::sleep(Duration::from_secs(40)).await;
                if !client
                    .heartbeat_maintenance(&claim, Duration::from_secs(120))
                    .await?
                {
                    return Err(report!(
                        "inline vector maintenance lost its publication lease"
                    ));
                }
            }
        };
        let result = tokio::select! {
            result = maintain_claimed_vector_indexes(client, &claim, primary_keys, object_store_options) => result,
            result = heartbeat => result,
        };
        match result {
            Ok(done) => {
                if !client.complete_maintenance(&claim).await? {
                    bail!("inline vector maintenance completion was fenced");
                }
                report.published += done.published;
                report.rebuilt += done.rebuilt;
                report.delta += done.delta;
                report.noop += done.noop;
                report.shards.extend(done.shards);
            }
            Err(error) => {
                let _ = client.fail_maintenance(&claim, &error.to_string()).await;
                return Err(error);
            }
        }
    }
    Ok(report)
}

/// Env-gated per-bucket build timing used to evaluate parallel catch-up.
/// Disabled by default; it never changes build or publication behaviour.
fn trace_bucket_timing(
    mode: &str,
    partition_desc: &str,
    bucket_id: u32,
    started: std::time::Instant,
) {
    if std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_none() {
        return;
    }
    println!(
        "VECTOR_BUCKET_TIMING mode={mode} partition={partition_desc} bucket={bucket_id} ms={}",
        started.elapsed().as_millis()
    );
    use std::io::Write as _;
    let _ = std::io::stdout().flush();
}

/// Mark a worker-owned index usable *before* it captures its source proof.
///
/// The availability flag is a table property change that bumps the vector index
/// epoch, and every source proof records the epoch it was captured under.
/// Flipping the flag after publication would therefore leave the fresh proof
/// with an already-stale epoch and send every query back to the legacy scan.
/// Marking first keeps capture and publication on one epoch; until a later
/// maintenance pass publishes a complete proof, queries keep falling back.
async fn ensure_worker_index_available(
    client: &MetaDataClient,
    table_id: &str,
) -> crate::Result<()> {
    let Some(info) = client.get_table_info_by_table_id(table_id).await? else {
        bail!("vector maintenance table '{table_id}' disappeared");
    };
    let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
    // Never mark a table with an unsupported visibility model (CDC) available:
    // maintenance refuses to publish for it just below.
    reject_unsupported_visibility(&properties)?;
    // An explicit `true` flag is the steady state. A missing flag is not good
    // enough even when the effective default reads as available (inline
    // tables): publication would then record epoch N and the post-publication
    // marker would write the flag and bump the epoch to N+1, immediately
    // staling the fresh proof.
    let explicit = properties
        .get(crate::vector_index::VECTOR_INDEX_AVAILABLE_KEY)
        .and_then(serde_json::Value::as_bool);
    if explicit == Some(true) {
        return Ok(());
    }
    crate::vector_index::mark_vector_index_available_for_table(client, &info, true)
        .await?;
    Ok(())
}

/// Build one durable claim's logical partition using protected output namespaces.
pub async fn maintain_claimed_vector_indexes(
    client: &MetaDataClient,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
) -> crate::Result<VerifiedMaintenanceReport> {
    ensure_worker_index_available(client, &claim.table_id).await?;
    maintain_source_snapshot(
        client,
        &claim.table_id,
        primary_keys,
        object_store_options,
        Some(claim),
    )
    .await
}

/// Publication-admission interval for the background catch-up, in milliseconds.
///
/// Zero or unset disables the throttle, so the default (strict proof) path is
/// unchanged. The lag-tolerant publication path is the one whose extra catalog
/// transactions were measured to regress the write tail, so it defaults to a
/// bounded cadence when enabled through the same knob.
fn catchup_min_publish_interval_millis() -> Option<i64> {
    std::env::var("LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|millis| *millis > 0)
}

async fn maintain_source_snapshot(
    client: &MetaDataClient,
    table_id: &str,
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
    claim: Option<&lakesoul_metadata::maintenance::MaintenanceClaim>,
) -> crate::Result<VerifiedMaintenanceReport> {
    let snapshot = client
        .vector_batch_metadata(table_id)
        .await?
        .ok_or_else(|| report!("vector maintenance table '{table_id}' was not found"))?;
    let table = &snapshot.table_info;
    let properties: serde_json::Value = serde_json::from_str(&table.properties)?;
    let configs = parse_vector_index_from_table_properties(&table.properties)?;
    let mut report = VerifiedMaintenanceReport::default();
    if configs.is_empty() {
        return Ok(report);
    }
    reject_unsupported_visibility(&properties)?;
    let (_, metadata_keys) = table.partitions.split_once(';').ok_or_else(|| {
        report!("unknown table primary-key metadata; refusing vector source proof")
    })?;
    let metadata_keys = metadata_keys
        .split(',')
        .filter(|key| !key.is_empty())
        .collect::<Vec<_>>();
    if primary_keys.is_empty()
        || metadata_keys != primary_keys.iter().map(String::as_str).collect::<Vec<_>>()
    {
        bail!("vector maintenance primary keys differ from the captured table keys")
    }
    let schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )?;
    validate_vector_index_configs(&configs, &schema, primary_keys)?;
    let key_kind =
        KeyCodec::new(KeyLayout::from_schema(&schema, primary_keys)?)?.kind_hash();
    if configs
        .iter()
        .any(|config| config.params.dim == 0 || config.params.nlist == 0)
    {
        bail!("vector dimension and nlist must be positive")
    }
    let schema_identity = if table.table_schema_arrow_ipc_json_hash.is_empty() {
        serde_json::to_string(&serde_json::from_str::<serde_json::Value>(
            &table.table_schema,
        )?)?
    } else {
        table.table_schema_arrow_ipc_json_hash.clone()
    };
    let index_epoch = source_index_epoch(&properties)?;
    if let Some(claim) = claim {
        let version = snapshot
            .partitions
            .iter()
            .find(|part| part.partition_desc == claim.partition_desc)
            .map(|part| part.version);
        if claim.table_id != table_id
            || claim.index_epoch > index_epoch
            || version.is_none_or(|version| version < claim.source_version)
        {
            bail!(
                "maintenance claim source frontier or partition lifetime no longer exists"
            );
        }
    }
    let catalog = client.vector_index_catalog();
    let pins = snapshot
        .index_views
        .iter()
        .map(|(prefix, view)| (prefix.clone(), view.commit_id))
        .collect::<Vec<_>>();
    // A catch-up that lags the DATA frontier is the normal case under
    // continuous writes: the delta it publishes covers exactly the files of this
    // snapshot and the following pass picks up newer commits. Pinning the lagging
    // snapshot is therefore required, not a race to retry.
    let read_views = catalog
        .acquire_snapshot_read_views_after_data_advance(
            &snapshot,
            &pins,
            "verified-vector-maintenance",
        )
        .await
        .map_err(|error| {
            report!("vector catch-up could not pin the source snapshot: {error}")
        })?;
    let source_store = IndexSourceStore::new(client.pooled_client().lock().await.clone());
    let mut store_options = object_store_options.clone();
    infer_s3_bucket(&table.table_path, &mut store_options);
    let store = store_for_files(&table.table_path, &store_options)?;

    // Keep both reader paths and canonical proof identities in metadata order.
    let mut groups: BTreeMap<(String, u32), (Vec<String>, Vec<String>, Vec<String>)> =
        BTreeMap::new();
    for file in &snapshot.data_files {
        if claim.is_some_and(|claim| claim.partition_desc != file.partition_desc) {
            continue;
        }
        let canonical = canonical_source_path(&file.path)?;
        let bucket = source_file_bucket(&canonical)?;
        let group = groups
            .entry((file.partition_desc.clone(), bucket))
            .or_default();
        group.0.push(file.path.clone());
        group.1.push(canonical);
        group.2.push(file.file_exist_cols.clone());
    }
    for table_config in configs {
        let config = table_config.to_vector_index_config()?;
        for ((partition_desc, bucket_id), (raw_files, canonical_files, file_columns)) in
            &groups
        {
            let group_started = std::time::Instant::now();
            let prefix = canonical_index_prefix(
                &table.table_path,
                partition_desc,
                *bucket_id,
                IndexKind::Vector,
                &config.column_name,
            )?;
            let base = snapshot.index_views.get(&prefix);
            let old = match base {
                Some(view) => source_store.lookup(view.commit_id).await?,
                None => None,
            };
            let old_guard_current = if let Some(base) = base {
                let token = source_store.head_token(&prefix).await?;
                if token
                    .as_ref()
                    .is_some_and(|token| token.commit_id != base.commit_id)
                {
                    bail!(
                        "verified vector snapshot changed during preparation; retry the complete source snapshot"
                    );
                }
                token.is_some_and(|token| token.table_guard_current)
            } else {
                false
            };
            let mut proof = IndexSourceSnapshot::capture(
                &snapshot,
                canonical_files,
                IndexSourceCapture {
                    partition_desc: partition_desc.clone(),
                    column: config.column_name.clone(),
                    bucket_id: *bucket_id,
                    index_epoch,
                    schema_identity: schema_identity.clone(),
                    codebook_id: uuid::Uuid::new_v4().to_string(),
                    visibility_complete: true,
                },
            )?;
            let reusable = old.as_ref().filter(|old| {
                old_guard_current
                    && proof_allows_delta(old, &proof)
                    && base.is_some_and(|view| {
                        IndexHeader::deserialize(&view.header).is_ok_and(|header| {
                            header.key_kind == key_kind
                                && header.dim == config.dim
                                && header.metric == config.metric
                                && header.total_bits == config.total_bits
                                && header.rotator_type == config.rotator_type
                        })
                    })
            });
            let pending_start =
                reusable.map(|old| old.source_files.len()).filter(|start| {
                    file_columns[*start..].iter().all(|columns| {
                        let fields =
                            columns.split(',').collect::<std::collections::HashSet<_>>();
                        fields.contains(config.column_name.as_str())
                            && primary_keys
                                .iter()
                                .all(|key| fields.contains(key.as_str()))
                    })
                });
            if let Some(old) = reusable {
                proof.codebook_id = old.codebook_id.clone();
                if old.source_files == proof.source_files {
                    read_views.ensure_valid()?;
                    if old.source_partition_version == proof.source_partition_version
                        && old.metadata_snapshot == proof.metadata_snapshot
                    {
                        report.noop += 1;
                        trace_bucket_timing(
                            "noop",
                            partition_desc,
                            *bucket_id,
                            group_started,
                        );
                        continue;
                    }
                    let base = base
                        .ok_or_else(|| report!("verified delta lacks captured base"))?;
                    let publication = IndexSourcePublication {
                        mode: CommitMode::Delta,
                        expected: (base.generation, base.version),
                        mutation_head: base.mutation_head.clone(),
                        mutation_records: base.mutation_records,
                        source: &proof,
                    };
                    if let Some(claim) = claim {
                        catalog
                            .commit_claimed_source(
                                &prefix,
                                &base.header,
                                &[],
                                publication,
                                claim,
                            )
                            .await?;
                    } else {
                        catalog
                            .commit_with_source(&prefix, &base.header, &[], publication)
                            .await?;
                    }
                    read_views.ensure_valid()?;
                    report.published += 1;
                    report.delta += 1;
                    report.shards.push(PublishedShard {
                        partition: partition_desc.clone(),
                        bucket: *bucket_id,
                        covered_data_files: proof.source_files.len(),
                        source_partition_version: Some(proof.source_partition_version),
                        published_unix_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |elapsed| elapsed.as_millis() as i64),
                    });
                    trace_bucket_timing(
                        "delta",
                        partition_desc,
                        *bucket_id,
                        group_started,
                    );
                    continue;
                }
            }

            let staging = if let Some(claim) = claim {
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("maintenance claim was lost before registering vector outputs");
                }
                Some(staging)
            } else {
                None
            };
            let builder = |files: Vec<String>| -> crate::Result<VectorShardIndexBuilder> {
                let builder = VectorShardIndexBuilder::new(
                    store.clone(),
                    config.clone(),
                    files,
                    primary_keys.to_vec(),
                    store_options.clone().into(),
                    None,
                )
                .with_index_prefix(prefix.clone());
                Ok(if let Some(staging) = &staging {
                    builder.with_output_subprefix(staging.clone())?
                } else {
                    builder
                })
            };
            let build_started = std::time::Instant::now();
            let mut mode = CommitMode::Rebuild;
            let mut built = None;
            // Apply the same drift policy as the inline writer. The background
            // catch-up used to append deltas forever, so an incrementally
            // loaded index kept its first commit's centroids and its probe
            // quality decayed with every commit (large for InnerProduct at
            // 200+ dimensions). Once any cluster's delta/base ratio passes the
            // configured threshold, retrain from the complete captured shard
            // snapshot instead of appending another delta.
            // Localized drift (a few hot clusters) is the LIRE local-rewrite
            // trigger: the CONSOLIDATE phase of the same worker claim rewrites
            // those clusters in place. Retraining every centroid is only needed
            // when drift is global, which the shard-level delta ratio measures.
            // Worker-managed tables (`vector_index_maintenance=deferred` with the
            // balanced policy) therefore rebuild on the shard ratio only; inline
            // tables keep the per-cluster ratio because nothing else maintains
            // their layout.
            // No extra switch: the table properties already declare the
            // intent. A worker-managed balanced table (deferred index
            // maintenance + shard-level ratio configured) delegates localized
            // drift to the local rewrite phase; everything else keeps the
            // per-cluster max_delta_ratio rebuild.
            let local_maintenance = table_config.management.shard_max_delta_ratio > 0.0
                && deferred_worker_owns_index(&properties)
                && balanced_policy_enabled(&table.properties);
            // Worker-managed tables fold their deltas locally every pass, so the
            // delta segment ratio cannot accumulate. Account the rows changed
            // since the last retrain from the durable mutation chain instead:
            // its entries are exactly the keys mutated since a rebuild cleared
            // it, and local rewrites preserve the chain.
            let stale_retrain = if local_maintenance {
                match base {
                    Some(view) => {
                        use lakesoul_vector::rabitq::mutation::load_state;
                        use lakesoul_vector::rabitq::segment::IndexStore;
                        let shard_store =
                            IndexStore::new(store.clone(), prefix.clone());
                        let stale = load_state(
                            &shard_store,
                            view.mutation_head.as_deref(),
                            view.mutation_records,
                            view.version,
                        )
                        .await
                        .map_err(|error| {
                            report!("vector stale-row accounting failed: {error}")
                        })?;
                        let live_rows: u64 = view
                            .segments
                            .iter()
                            .map(|segment| u64::from(segment.num_vectors))
                            .sum();
                        stale_rows_require_retrain(
                            stale.entry_count() as u64,
                            live_rows,
                            table_config.management.shard_max_delta_ratio,
                        )
                    }
                    None => false,
                }
            } else {
                false
            };
            let should_rebuild = config.rebuild_mode.eq_ignore_ascii_case("auto")
                && (stale_retrain
                    || base.is_some_and(|view| {
                        drift_rebuild_required(
                            &view.cluster_stats(),
                            config.max_delta_ratio,
                            table_config.management.shard_max_delta_ratio,
                            local_maintenance,
                        )
                    }));
            if !should_rebuild && let (Some(start), Some(base)) = (pending_start, base) {
                // Publication-admission throttle: the background catch-up may
                // publish a proof that lags the live DATA frontier, and each such
                // publication costs a mutation object write plus a catalog
                // transaction that competes with the writer. Bounding the cadence
                // per shard keeps the freshness benefit without the write-tail
                // regression. Disabled unless a positive interval is configured.
                if let Some(min_interval) = catchup_min_publish_interval_millis() {
                    let age = catalog
                        .head_commit_age_millis(&prefix)
                        .await
                        .map_err(|error| {
                            report!("vector catch-up could not read the head commit age: {error}")
                        })?;
                    if let Some(age) = age {
                        if age < min_interval {
                            if std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_some()
                            {
                                println!(
                                    "VECTOR_CATCHUP_THROTTLED bucket={bucket_id} age_ms={age} min_interval_ms={min_interval}"
                                );
                            }
                            continue;
                        }
                    }
                }
                read_views.ensure_valid()?;
                let delta = builder(raw_files[start..].to_vec())?
                    .with_base(to_resolved_index(&prefix, base)?);
                let result = tokio::select! {
                    result = delta.build() => result,
                    _ = read_views.cancelled() => bail!("vector build lease expired; retry a fresh snapshot"),
                };
                read_views.ensure_valid()?;
                if let Ok(outcome) = result {
                    mode = CommitMode::Delta;
                    built = Some(outcome);
                }
                // Sparse/missing-vector suffixes and incompatible persisted
                // artifacts recover only from the complete captured MOR shard.
            }
            let built = match built {
                Some(built) => built,
                None => {
                    proof.codebook_id = uuid::Uuid::new_v4().to_string();
                    read_views.ensure_valid()?;
                    let rebuild = builder(raw_files.clone())?;
                    let result = tokio::select! {
                        result = rebuild.rebuild() => result,
                        _ = read_views.cancelled() => bail!("vector rebuild lease expired; retry a fresh snapshot"),
                    };
                    read_views.ensure_valid()?;
                    let rebuilt = result.map_err(|error| report!(
                        "RequiresRebuild: complete MOR rebuild for '{prefix}' failed: {error}"
                    ))?;
                    if !rebuilt
                        .new_segments
                        .iter()
                        .any(|segment| segment.num_vectors > 0)
                    {
                        bail!(
                            "RequiresRebuild: '{prefix}' has no non-null vector anchors"
                        )
                    }
                    rebuilt
                }
            };
            read_views
                .ensure_valid()
                .map_err(|error| report!("vector catch-up lost its read pin after building bucket {bucket_id}: {error}"))?;
            let build_ms = build_started.elapsed().as_millis();
            let publish_started = std::time::Instant::now();
            let mut segments = to_catalog_segments(&built.new_segments);
            // The native batch path validates that the union of segment
            // data_files exactly equals the snapshot's file set. Builder
            // entries carry raw paths; publish the proof's canonical file set
            // on full rebuilds so object identities match exactly.
            if mode == CommitMode::Rebuild {
                for segment in &mut segments {
                    segment.data_files = proof.source_files.iter().map(|file| file.path.clone()).collect();
                }
            }
            let published = if let Some(claim) = claim {
                lakesoul_vector::vector_commit::commit_claimed_vector_build(
                    &store,
                    &catalog,
                    &prefix,
                    &built.header,
                    segments,
                    built.upserted_keys,
                    mode,
                    base,
                    &proof,
                    claim,
                )
                .await
                .map_err(|error| {
                    report!(
                        "vector catch-up could not publish bucket {bucket_id}: {error}"
                    )
                })?
            } else {
                commit_vector_build_with_source(
                    &store,
                    &catalog,
                    &prefix,
                    &built.header,
                    segments,
                    built.upserted_keys,
                    mode,
                    base,
                    &proof,
                )
                .await
                .map_err(|error| {
                    report!(
                        "vector catch-up could not publish bucket {bucket_id}: {error}"
                    )
                })?
            };
            read_views.ensure_valid().map_err(|error| {
                report!("vector catch-up lost its read pin after publishing bucket {bucket_id}: {error}")
            })?;
            if published.is_none() {
                bail!(
                    "vector shard '{prefix}' was not published; retry a fresh source/index snapshot"
                )
            }
            if std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_some() {
                println!(
                    "VECTOR_CATCHUP_PHASE bucket={bucket_id} mode={:?} suffix_files={} build_ms={build_ms} publish_ms={}",
                    mode,
                    proof.source_files.len(),
                    publish_started.elapsed().as_millis(),
                );
            }
            report.published += 1;
            report.shards.push(PublishedShard {
                partition: partition_desc.clone(),
                bucket: *bucket_id,
                covered_data_files: proof.source_files.len(),
                source_partition_version: Some(proof.source_partition_version),
                published_unix_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_millis() as i64),
            });
            match mode {
                CommitMode::Rebuild => report.rebuilt += 1,
                CommitMode::Delta => report.delta += 1,
            }
            trace_bucket_timing(
                match mode {
                    CommitMode::Delta => "delta",
                    CommitMode::Rebuild => "rebuild",
                },
                partition_desc,
                *bucket_id,
                group_started,
            );
        }
    }
    read_views.ensure_valid()?;
    // A successful catch-up/maintenance publication makes the index usable by
    // the native/planner fast path. Without this the table property stays
    // false after worker builds and every query silently falls back to the
    // legacy scan (measured ~4x slower p99).
    if report.published + report.rebuilt + report.delta > 0 {
        if let Some(current) = client.get_table_info_by_table_id(table_id).await? {
            crate::vector_index::mark_vector_index_available_for_table(
                client,
                &current,
                true,
            )
            .await?;
        }
    }
    Ok(report)
}

pub(crate) fn proof_allows_delta(
    old: &IndexSourceSnapshot,
    current: &IndexSourceSnapshot,
) -> bool {
    old.protocol_version == INDEX_SOURCE_PROTOCOL_VERSION
        && old.visibility_complete
        && old.table_id == current.table_id
        && old.table_path == current.table_path
        && old.partition_desc == current.partition_desc
        && old.column == current.column
        && old.bucket_id == current.bucket_id
        && old.index_epoch == current.index_epoch
        && old.schema_identity == current.schema_identity
        && old.schema == current.schema
        && old.table_properties == current.table_properties
        && old.source_partition_version <= current.source_partition_version
        && current.source_files.starts_with(&old.source_files)
        && current
            .metadata_snapshot
            .starts_with(&old.metadata_snapshot)
        && (old.source_partition_version < current.source_partition_version
            || (old.metadata_snapshot == current.metadata_snapshot
                && old.source_files == current.source_files))
}

/// Whether the whole-shard drift rebuild must run.
///
/// Worker-managed balanced tables delegate localized drift to the local rewrite
/// phase and only retrain when the shard-level delta ratio says the drift is
/// global. Inline tables keep the per-cluster trigger because nothing else
/// maintains their cluster layout.
fn drift_rebuild_required(
    stats: &[lakesoul_metadata::index_catalog::ClusterIndexStat],
    per_cluster_ratio: f32,
    shard_ratio: f32,
    local_maintenance: bool,
) -> bool {
    if local_maintenance {
        shard_ratio > 0.0 && shard_delta_ratio(stats) > shard_ratio
    } else {
        stats
            .iter()
            .any(|cluster| cluster.delta_ratio() > per_cluster_ratio)
    }
}

/// Whether the rows changed since the last whole-shard retrain justify a new
/// training pass.
///
/// Local COW rewrites fold delta postings into base segments, which is what
/// keeps a cluster's segment count and the query latency bounded. That folding
/// also erases the `delta_vectors` signal the drift policy used to watch, so a
/// long-running upsert stream could keep its delta ratio near zero forever and
/// never retrain its centroids. The durable mutation chain still records every
/// changed key until a retrain clears it, so its live entry count is the honest
/// "stale rows since the last retrain" signal. Comparing it with the live row
/// count makes the rebuild cadence scale with the dataset (a 1M-row shard is
/// retrained after the same *fraction* of churn as a 100k-row shard), and
/// disabled ratios (`0`) keep the old behaviour.
pub fn stale_rows_require_retrain(stale_rows: u64, live_rows: u64, ratio: f32) -> bool {
    ratio > 0.0
        && live_rows > 0
        && stale_rows as f64 > f64::from(ratio) * live_rows as f64
}

/// Whether the table declares worker-owned index maintenance
/// (`vector_index_maintenance = deferred`). Deferred writes only append data
/// files, so the durable worker owns catch-up and local layout rewrites; the
/// inline path must keep its own drift rebuild.
fn deferred_worker_owns_index(properties: &serde_json::Value) -> bool {
    properties
        .get("vector_index_maintenance")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("deferred"))
}

/// Eligibility for the optional balanced optimizer, never a restriction on
/// LakeSoul table creation or its underlying CDC/MOR write/read semantics.
pub fn balanced_visibility_supported(properties: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(properties)
        .is_ok_and(|value| reject_unsupported_visibility(&value).is_ok())
}

fn reject_unsupported_visibility(properties: &serde_json::Value) -> crate::Result<()> {
    if !properties.is_object() {
        bail!("table properties must be a JSON object")
    }
    let cdc = match properties.get("use_cdc") {
        None | Some(serde_json::Value::Bool(false)) => false,
        Some(serde_json::Value::Bool(true)) => true,
        Some(serde_json::Value::String(value)) if value == "false" => false,
        Some(serde_json::Value::String(value)) if value == "true" => true,
        Some(_) => bail!("unknown use_cdc value; refusing vector source proof"),
    };
    let change_column = match properties.get("lakesoul_cdc_change_column") {
        None => false,
        Some(serde_json::Value::String(value)) => !value.is_empty(),
        Some(_) => bail!("unknown CDC change column; refusing vector source proof"),
    };
    if cdc || change_column {
        bail!(
            "verified vector maintenance does not publish for CDC tables; CDC-aware MOR is required"
        )
    }
    Ok(())
}

pub(crate) fn source_index_epoch(properties: &serde_json::Value) -> crate::Result<i64> {
    let epoch = match properties.get(VECTOR_INDEX_EPOCH_KEY) {
        None => 0,
        Some(serde_json::Value::String(value)) => value
            .parse::<i64>()
            .map_err(|_| report!("invalid vector_index_epoch"))?,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| report!("invalid vector_index_epoch"))?,
    };
    if epoch < 0 {
        bail!("negative vector_index_epoch")
    }
    Ok(epoch)
}

fn to_resolved_index(
    prefix: &str,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> crate::Result<ResolvedIndex> {
    let segments = view
        .segments
        .iter()
        .map(|segment| lakesoul_vector::SegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            segment_filename: segment.filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: segment.data_files.clone(),
            birth_version: segment.birth_version,
        })
        .collect::<Vec<_>>();
    Ok(ResolvedIndex {
        kind: IndexKind::Vector,
        index_prefix: prefix.to_string(),
        commit_id: view.commit_id,
        generation: view.generation,
        version: view.version,
        header: view.header.clone(),
        segments: serde_json::to_value(segments)?,
        mutation_head: view.mutation_head.clone(),
        mutation_records: view.mutation_records,
    })
}

/// Read raw vector rows for `keys` from the shard's source data files.
///
/// The key order is preserved; any duplicate/unresolvable key is an error so a
/// maintenance rewrite never silently drops a vector.
#[allow(clippy::too_many_arguments)]
async fn load_raw_vectors_for_keys(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    raw_files: &[String],
    bucket_name: &str,
    schema: &arrow::datatypes::Schema,
    column: &str,
    dim: usize,
    primary_keys: &[String],
    keys: &[lakesoul_vector::IndexKey],
) -> crate::Result<Vec<Vec<f32>>> {
    use arrow::array::Array as _;
    use arrow::datatypes::DataType;
    use lakesoul_io::file_format::PhysicalFormat;
    use lakesoul_io::pk_locator::{VectorBlockSource, take_multi_file_ranked};
    use object_store::path::Path as StorePath;

    let vector_field = std::sync::Arc::new(
        schema
            .field_with_name(column)
            .map_err(|error| report!("maintenance vector column: {error}"))?
            .clone(),
    );
    let key_types = primary_keys
        .iter()
        .map(|key| {
            schema
                .field_with_name(key)
                .map(|field| field.data_type().clone())
                .map_err(|error| report!("maintenance key column: {error}"))
        })
        .collect::<crate::Result<Vec<DataType>>>()?;
    let mut sources = Vec::with_capacity(raw_files.len());
    let mut ranks = Vec::with_capacity(raw_files.len());
    // `store_for_files` roots the local object store at the process CWD, while
    // a `file://` source path is absolute. Read local sources through a
    // root-level store so both the test (temp dir) and production layouts
    // resolve the same bytes.
    let mut local_root: Option<std::sync::Arc<dyn object_store::ObjectStore>> = None;
    for (rank, raw) in raw_files.iter().enumerate() {
        let (source_store, location) = if let Some(rest) = raw
            .strip_prefix("s3://")
            .or_else(|| raw.strip_prefix("s3a://"))
        {
            (
                std::sync::Arc::clone(store),
                StorePath::from(
                    rest.strip_prefix(&format!("{bucket_name}/")).unwrap_or(rest),
                ),
            )
        } else {
            let root = match &local_root {
                Some(root) => std::sync::Arc::clone(root),
                None => {
                    let root: std::sync::Arc<dyn object_store::ObjectStore> =
                        std::sync::Arc::new(
                            object_store::local::LocalFileSystem::new_with_prefix("/")
                                .map_err(|error| {
                                    report!("maintenance local store: {error}")
                                })?,
                        );
                    local_root = Some(std::sync::Arc::clone(&root));
                    root
                }
            };
            (
                root,
                StorePath::from(
                    raw.trim_start_matches("file://").trim_start_matches('/'),
                ),
            )
        };
        let format = PhysicalFormat::from_extension(location.as_ref())
            .map_err(|error| report!("maintenance source format: {error}"))?;
        let source = VectorBlockSource::open_cached(
            source_store,
            &location,
            format,
            primary_keys,
            &key_types,
            &vector_field,
        )
        .await
        .ok_or_else(|| report!("maintenance cannot open source {raw}"))?;
        sources.push(source);
        ranks.push(rank as u64);
    }
    let keys_for_read = keys.to_vec();
    let array = tokio::task::spawn_blocking(move || {
        take_multi_file_ranked(&sources, &ranks, &keys_for_read)
    })
    .await
    .map_err(|error| report!("maintenance raw-read task failed: {error}"))?
    .ok_or_else(|| report!("maintenance cannot resolve rows uniquely"))?;
    let list = array
        .as_any()
        .downcast_ref::<arrow::array::FixedSizeListArray>()
        .ok_or_else(|| report!("maintenance vector column is not FixedSizeList"))?;
    let values = list
        .values()
        .as_any()
        .downcast_ref::<arrow::array::Float32Array>()
        .ok_or_else(|| report!("maintenance vector values are not Float32"))?
        .values();
    if list.len() != keys.len() || list.value_length() as usize != dim {
        bail!("maintenance source rows do not match the index rows");
    }
    Ok((0..list.len())
        .map(|row| {
            let start = list.value_offset(row) as usize;
            values[start..start + dim].to_vec()
        })
        .collect())
}

/// LIRE only merges small clusters: the two closest clusters must both sit
/// below the shard average times the configured ratio (0 disables the gate).
fn merge_watermark_allows(
    cluster_a_rows: u64,
    cluster_b_rows: u64,
    total_rows: u64,
    cluster_count: usize,
    ratio: f64,
) -> bool {
    if ratio <= 0.0 || cluster_count == 0 {
        return true;
    }
    let average = total_rows as f64 / cluster_count as f64;
    let limit = ratio * average;
    (cluster_a_rows as f64) <= limit && (cluster_b_rows as f64) <= limit
}

/// Delete selector objects that are no longer referenced by any commit header
/// of one shard. Selectors are content-addressed and immutable; a selector is
/// retained while any catalog commit (including older generations awaiting
/// reader-pin expiry) still names it, so pinned readers never lose their
/// artifact.
pub(crate) async fn cleanup_unreferenced_selectors(
    client: &MetaDataClient,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    index_prefix: &str,
    keep_generations: u64,
    grace_seconds: u64,
) -> crate::Result<usize> {
    use futures::StreamExt as _;
    use object_store::ObjectStoreExt as _;
    use lakesoul_vector::rabitq::segment::IndexHeader;

    let pool = client.pooled_client().lock().await.clone();
    let rows = pool
        .query(
            "select c.generation,c.superseded_at,c.header from index_commit c \
             join index_shard s on s.shard_id=c.shard_id \
             where s.kind='vector' and s.index_prefix=$1",
            lakesoul_metadata::QueryType::RO,
            &[&index_prefix],
        )
        .await?;
    let current_generation = rows
        .iter()
        .map(|row| row.try_get::<_, i64>(0))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .max()
        .unwrap_or(0) as u64;
    let cutoff = current_generation.saturating_sub(keep_generations.saturating_sub(1));
    let grace = chrono::Duration::from_std(std::time::Duration::from_secs(grace_seconds))
        .map_err(|error| report!("selector GC grace: {error}"))?;
    let deadline = chrono::Utc::now() - grace;
    let mut referenced = std::collections::HashSet::new();
    for row in rows {
        let generation: i64 = row.try_get(0)?;
        let superseded: Option<chrono::DateTime<chrono::Utc>> = row.try_get(1)?;
        let header: Vec<u8> = row.try_get(2)?;
        // Retain the selector while any commit that may still be read names
        // it: generations in the keep window, or superseded within grace.
        let expired = (generation as u64) < cutoff
            && superseded.is_some_and(|at| at <= deadline);
        if expired {
            continue;
        }
        if let Ok(header) = IndexHeader::deserialize(&header) {
            if let Some(path) = header.selector_path {
                referenced.insert(format!("{}/{}", index_prefix.trim_end_matches('/'), path));
            }
        }
    }
    let directory =
        object_store::path::Path::from(format!("{}/_selectors", index_prefix.trim_end_matches('/')));
    let mut stream = store.list(Some(&directory));
    let mut deleted = 0usize;
    while let Some(item) = stream.next().await {
        let meta = item?;
        let key = meta.location.to_string();
        if referenced.contains(&key) {
            continue;
        }
        match store.delete(&meta.location).await {
            Ok(()) => deleted += 1,
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(deleted)
}

fn split_watermark_allows(
    largest_cluster_rows: u64,
    total_rows: u64,
    cluster_count: usize,
    ratio: f64,
) -> bool {
    if ratio <= 0.0 || cluster_count == 0 {
        return true;
    }
    let average = total_rows as f64 / cluster_count as f64;
    largest_cluster_rows as f64 >= ratio * average
}

fn to_catalog_segments(
    segments: &[lakesoul_vector::SegmentEntry],
) -> Vec<VectorSegmentEntry> {
    segments
        .iter()
        .map(|segment| VectorSegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            filename: segment.segment_filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: segment.data_files.clone(),
            birth_version: segment.birth_version,
        })
        .collect()
}

fn infer_s3_bucket(table_path: &str, options: &mut HashMap<String, String>) {
    if !options.contains_key("fs.s3a.bucket")
        && let Some(rest) = table_path
            .strip_prefix("s3://")
            .or_else(|| table_path.strip_prefix("s3a://"))
    {
        let bucket = rest.split('/').next().unwrap_or_default();
        if !bucket.is_empty() {
            options.insert("fs.s3a.bucket".to_string(), bucket.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::balanced_policy_enabled;

    #[test]
    fn policy_requires_canonical_typed_object() {
        assert!(balanced_policy_enabled(
            r#"{"vector_maintenance":{"mode":"balanced"}}"#
        ));
        for invalid in [
            "{}",
            "not-json",
            r#"{"vector_maintenance":"balanced"}"#,
            r#"{"vector_maintenance":{"mode":"other"}}"#,
            r#"{"vector_maintenance":{"mode":true}}"#,
        ] {
            assert!(!balanced_policy_enabled(invalid));
        }
    }
}

/// Consolidate a complete proven shard using its existing encoded codebook.
/// Source/index changes reject the prepared output; the queue retries a fresh
/// snapshot and never promotes stale codes across a different source lineage.
pub async fn consolidate_claimed_vector_indexes(
    client: &MetaDataClient,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
    object_store_options: &HashMap<String, String>,
    max_segments_per_cluster: usize,
) -> crate::Result<usize> {
    use lakesoul_vector::rabitq::mutation::load_state;
    use lakesoul_vector::rabitq::segment::{
        IndexStore, read_segment_full, read_selector_for_header,
        write_selector_versioned,
    };
    if max_segments_per_cluster == 0 {
        bail!("vector segment budget must be positive");
    }
    let snapshot = client
        .vector_batch_metadata(&claim.table_id)
        .await?
        .ok_or_else(|| report!("maintenance table no longer exists"))?;
    let table = &snapshot.table_info;
    if !balanced_policy_enabled(&table.properties) {
        bail!("vector worker requires balanced table policy");
    }
    let properties: serde_json::Value = serde_json::from_str(&table.properties)?;
    reject_unsupported_visibility(&properties)?;
    let epoch = source_index_epoch(&properties)?;
    if epoch < claim.index_epoch {
        bail!("maintenance epoch is ahead of the source table");
    }
    let partition = snapshot
        .partitions
        .iter()
        .find(|part| part.partition_desc == claim.partition_desc)
        .ok_or_else(|| report!("maintenance partition lifetime ended"))?;
    if partition.version < claim.source_version {
        bail!("maintenance source version was reset");
    }
    let configs = parse_vector_index_from_table_properties(&table.properties)?;
    let catalog = client.vector_index_catalog();
    let pins: Vec<_> = snapshot
        .index_views
        .iter()
        .map(|(prefix, view)| (prefix.clone(), view.commit_id))
        .collect();
    let read_views = catalog
        .acquire_snapshot_read_views(&snapshot, &pins, "encoded-vector-maintenance")
        .await?;
    let source_store = catalog.source_store().await;
    let mut options = object_store_options.clone();
    infer_s3_bucket(&table.table_path, &mut options);
    let store = store_for_files(&table.table_path, &options)?;
    let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    for file in &snapshot.data_files {
        if file.partition_desc != claim.partition_desc {
            continue;
        }
        let path = canonical_source_path(&file.path)?;
        groups
            .entry(source_file_bucket(&path)?)
            .or_default()
            .push(path);
    }
    let mut published = 0;
    for config in configs {
        for (bucket, files) in &groups {
            let prefix = canonical_index_prefix(
                &table.table_path,
                &claim.partition_desc,
                *bucket,
                IndexKind::Vector,
                &config.column,
            )?;
            let view = snapshot
                .index_views
                .get(&prefix)
                .ok_or_else(|| report!("catch up vector shard before consolidation"))?;
            let mut counts = BTreeMap::new();
            for segment in &view.segments {
                *counts.entry(segment.cluster_id).or_insert(0usize) += 1;
            }
            if counts
                .values()
                .all(|count| *count <= max_segments_per_cluster)
                && u64::from(view.mutation_records) < max_segments_per_cluster as u64
            {
                continue;
            }
            let max_input = match properties
                .get("vector_maintenance")
                .and_then(|policy| policy.get("max_compaction_input_bytes"))
            {
                Some(value) => {
                    value.as_u64().filter(|value| *value > 0).ok_or_else(|| {
                        report!("max_compaction_input_bytes must be a positive integer")
                    })?
                }
                None => 2 * 1024 * 1024 * 1024,
            };
            let input_bytes = view
                .segments
                .iter()
                .try_fold(0u64, |total, segment| total.checked_add(segment.file_size))
                .ok_or_else(|| report!("encoded compaction byte count overflow"))?;
            if input_bytes > max_input {
                bail!(
                    "encoded compaction needs {input_bytes} input bytes, above the configured {max_input} byte budget; split the shard or raise the worker budget"
                );
            }
            let proof = source_store.lookup(view.commit_id).await?.ok_or_else(|| {
                report!("consolidation requires a verified source snapshot")
            })?;
            if !proof.visibility_complete {
                bail!("consolidation cannot infer visibility from legacy segments");
            }
            let expected = IndexSourceSnapshot::capture(
                &snapshot,
                files,
                IndexSourceCapture {
                    partition_desc: claim.partition_desc.clone(),
                    column: config.column.clone(),
                    bucket_id: *bucket,
                    index_epoch: epoch,
                    schema_identity: proof.schema_identity.clone(),
                    codebook_id: proof.codebook_id.clone(),
                    visibility_complete: true,
                },
            )?;
            let token = source_store
                .head_token(&prefix)
                .await?
                .ok_or_else(|| report!("consolidation head disappeared"))?;
            if expected != proof
                || !token.table_guard_current
                || token.commit_id != view.commit_id
            {
                bail!("consolidation source proof changed; catch up a fresh snapshot");
            }
            if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                println!("CLUSTER_REWRITE_PROOF_OK prefix={prefix} bytes={input_bytes}");
            }
            let staging = format!(
                "_builds/{}-{}",
                claim.lease_token,
                uuid::Uuid::new_v4().simple()
            );
            if !client
                .register_index_staging(claim, &prefix, &staging)
                .await?
            {
                bail!("maintenance claim expired before encoded output registration");
            }
            let source = IndexStore::new(store.clone(), prefix.clone());
            let output = IndexStore::new(
                store.clone(),
                format!("{}/{staging}", prefix.trim_end_matches('/')),
            );
            let segments = crate::vector_batch::segment_entries(view);
            let header = IndexHeader::deserialize(&view.header)?;
            read_views.ensure_valid()?;
            let mutation = load_state(
                &source,
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            )
            .await?;
            let compacted = tokio::select! {
                result = lakesoul_vector::compaction::compact_encoded_snapshot(&source, &output, &header, &segments, Some(&mutation)) => result?,
                _ = read_views.cancelled() => bail!("encoded compaction lost its pinned source lease"),
            };
            read_views.ensure_valid()?;
            if compacted.header.serialize() != view.header {
                bail!("encoded compaction changed the codebook header");
            }
            let mut segments = compacted.segments;
            for segment in &mut segments {
                segment.segment_filename =
                    format!("{staging}/{}", segment.segment_filename);
            }
            let committed = lakesoul_vector::vector_commit::commit_claimed_vector_build(
                &store,
                &catalog,
                &prefix,
                &view.header,
                to_catalog_segments(&segments),
                Vec::new(),
                CommitMode::Rebuild,
                Some(view),
                &proof,
                claim,
            )
            .await?;
            read_views.ensure_valid()?;
            if committed.is_none() {
                bail!("encoded compaction publication was discarded");
            }
            crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(&prefix);
            published += 1;
        }
    }
    Ok(published)
}

/// Fold the current posting of every dirty cluster (anchor + all deltas, with
/// the durable mutation state applied) into one new v0 base segment and publish
/// it atomically in the same generation. This is the default CONSOLIDATE action
/// for worker-managed balanced tables: localized drift is rewritten locally,
/// while a generation-bump repack runs only when the durable mutation chain
/// exceeds its bound. Both reuse the claim, exact-CID pins and staging
/// registration of the bounded consolidation path.
pub async fn consolidate_claimed_vector_clusters(
    client: &MetaDataClient,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
    object_store_options: &HashMap<String, String>,
    max_segments_per_cluster: usize,
) -> crate::Result<usize> {
    use std::sync::Arc;

    use arrow::array::{Array as _, FixedSizeListArray};
    use arrow::datatypes::DataType;
    use lakesoul_io::file_format::PhysicalFormat;
    use lakesoul_io::pk_locator::{VectorBlockSource, take_multi_file_ranked};
    use lakesoul_metadata::index_catalog::{
        VectorClusterLayoutReplacement, VectorRunReplacement,
    };
    use lakesoul_vector::rabitq::cluster_maintenance::{
        build_cluster_segments, split_cluster,
    };
    use lakesoul_vector::rabitq::segment::{
        read_segment_full, read_selector_for_header, segment_filename,
        write_selector_versioned,
    };
    use object_store::path::Path as StorePath;
    use lakesoul_vector::rabitq::mutation::load_state;
    use lakesoul_vector::rabitq::segment::IndexStore;
    if max_segments_per_cluster == 0 {
        bail!("vector cluster rewrite requires a positive segment target");
    }
    let snapshot = client
        .vector_batch_metadata(&claim.table_id)
        .await?
        .ok_or_else(|| report!("maintenance table no longer exists"))?;
    let table = &snapshot.table_info;
    if !balanced_policy_enabled(&table.properties) {
        bail!("vector worker requires balanced table policy");
    }
    let properties: serde_json::Value = serde_json::from_str(&table.properties)?;
    reject_unsupported_visibility(&properties)?;
    let epoch = source_index_epoch(&properties)?;
    if epoch < claim.index_epoch {
        bail!("maintenance epoch is ahead of the source table");
    }
    let partition = snapshot
        .partitions
        .iter()
        .find(|part| part.partition_desc == claim.partition_desc)
        .ok_or_else(|| report!("maintenance partition lifetime ended"))?;
    if partition.version < claim.source_version {
        bail!("maintenance source version was reset");
    }
    let configs = parse_vector_index_from_table_properties(&table.properties)?;
    let catalog = client.vector_index_catalog();
    let pins: Vec<_> = snapshot
        .index_views
        .iter()
        .map(|(prefix, view)| (prefix.clone(), view.commit_id))
        .collect();
    let read_views = catalog
        .acquire_snapshot_read_views(&snapshot, &pins, "cluster-vector-maintenance")
        .await?;
    let source_store = catalog.source_store().await;
    let mut options = object_store_options.clone();
    infer_s3_bucket(&table.table_path, &mut options);
    let store = store_for_files(&table.table_path, &options)?;
    let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    let mut raw_groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    for file in &snapshot.data_files {
        if file.partition_desc != claim.partition_desc {
            continue;
        }
        let path = canonical_source_path(&file.path)?;
        let bucket = source_file_bucket(&path)?;
        groups.entry(bucket).or_default().push(path);
        raw_groups.entry(bucket).or_default().push(file.path.clone());
    }
    // Split maintenance needs the captured table schema and raw vectors; the
    // rewrite path never touches either.
    let split_mode = std::env::var("LAKESOUL_VECTOR_CLUSTER_SPLIT")
        .is_ok_and(|value| value == "1");
    let (_, metadata_keys) = table
        .partitions
        .split_once(';')
        .ok_or_else(|| report!("unknown table primary-key metadata; refusing vector split"))?;
    let primary_keys: Vec<String> = metadata_keys
        .split(',')
        .filter(|key| !key.is_empty())
        .map(str::to_string)
        .collect();
    let schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )?;
    let mut published = 0usize;
    for config in configs {
        for (bucket, files) in &groups {
            let prefix = canonical_index_prefix(
                &table.table_path,
                &claim.partition_desc,
                *bucket,
                IndexKind::Vector,
                &config.column,
            )?;
            let Some(view) = snapshot.index_views.get(&prefix) else {
                continue;
            };
            // The periodic retrain (stale-row ratio) is what folds the mutation
            // chain by default; an explicit `LAKESOUL_VECTOR_AUTO_REPACK_MUTATIONS`
            // re-enables the layout-only repack for operators. The chain itself
            // stays bounded between retrains by the write-path checkpoint merge.
            let auto_repack_mutations = std::env::var("LAKESOUL_VECTOR_AUTO_REPACK_MUTATIONS")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(0);
            // The version bound is off by default: same-generation versions grow
            // with every merge/delta publication, so repacking on versions would
            // turn the periodic fold into a rewrite per round. Mutation-chain
            // growth is the durable query cost; a positive value re-enables the
            // version dimension for experiments.
            let auto_repack_versions = std::env::var("LAKESOUL_VECTOR_AUTO_REPACK_VERSIONS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let pressure = RepackPressure {
                version: view.version,
                mutation_records: view.mutation_records,
            };
            if std::env::var("LAKESOUL_VECTOR_CLUSTER_REPACK")
                .is_ok_and(|value| value == "1")
                || (balanced_policy_enabled(&table.properties)
                    && repack_triggered(
                        pressure,
                        auto_repack_versions,
                        auto_repack_mutations,
                    ))
            {
                let source = IndexStore::new(store.clone(), prefix.clone());
                let header = IndexHeader::deserialize(&view.header)?;
                let mutation = load_state(
                    &source,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
                .await?;
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("repack claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                let core_segments = crate::vector_batch::segment_entries(view);
                let (repacked, _bytes) = lakesoul_vector::compaction::repack_compacted_shard(
                    &source,
                    &output,
                    &header,
                    &core_segments,
                    &mutation,
                    view.version,
                )
                .await
                .map_err(|error| report!("repack shard: {error}"))?;
                let mut replacements = to_catalog_segments(&repacked);
                for segment in &mut replacements {
                    segment.filename = format!("{staging}/{}", segment.filename);
                }
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "REPACK_COMMIT_TRY prefix={prefix} selected={} outputs={}",
                        view.segments.len(),
                        replacements.len()
                    );
                }
                // Generation-bump encoded rebuild: mutation is applied and the
                // chain cleared, so vector GC can reclaim the old generation.
                let proof = source_store.lookup(view.commit_id).await?.ok_or_else(|| {
                    report!("repack requires a verified source snapshot")
                })?;
                for segment in &mut replacements {
                    segment.data_files = proof.source_files.iter().map(|file| file.path.clone()).collect();
                }
                let committed = lakesoul_vector::vector_commit::commit_claimed_vector_build(
                    &store,
                    &catalog,
                    &prefix,
                    &view.header,
                    replacements.clone(),
                    Vec::new(),
                    CommitMode::Rebuild,
                    Some(view),
                    &proof,
                    claim,
                )
                .await?
                .ok_or_else(|| report!("repack produced no publishable segments"))?;
                read_views.ensure_valid()?;
                if committed.generation <= view.generation {
                    bail!("repack publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                continue;
            }
            // LIRE local rebuild: fold every cluster that received delta
            // postings into one new base segment holding the current posting +
            // the new vectors with the mutation state applied, published as an
            // atomic same-generation layout replacement. Clusters that did not
            // drift keep their current segment, so the work stays proportional
            // to the changed rows instead of the shard size.
            let stats = view.cluster_stats();
            let targets = local_rewrite_targets(&stats);
            if targets.is_empty() {
                continue;
            }
            if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                println!(
                    "CLUSTER_REWRITE prefix={prefix} clusters={} dirty={}",
                    stats.len(),
                    targets.len()
                );
            }
            let source = IndexStore::new(store.clone(), prefix.clone());
            let header = IndexHeader::deserialize(&view.header)?;
            let mutation = load_state(
                &source,
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            )
            .await?;
            let core_entries = crate::vector_batch::segment_entries(view);
            // Bounded pass: a publication folds at most one batch of dirty
            // clusters, and one claim publishes at most a fixed number of
            // batches, so a large backlog cannot hold the claim past its lease.
            let clusters_per_publication =
                std::env::var("LAKESOUL_VECTOR_CLUSTER_REWRITE_BATCH")
                    .ok()
                    .and_then(|value| value.parse::<usize>().ok())
                    .filter(|value| *value > 0)
                    .unwrap_or(64);
            let max_publications =
                std::env::var("LAKESOUL_VECTOR_CLUSTER_REWRITE_PUBLICATIONS")
                    .ok()
                    .and_then(|value| value.parse::<usize>().ok())
                    .filter(|value| *value > 0)
                    .unwrap_or(8);
            let mut byte_budget: u64 = 256 * 1024 * 1024;
            let mut publications = 0usize;
            for chunk in targets.chunks(clusters_per_publication) {
                if publications >= max_publications || byte_budget == 0 {
                    break;
                }
                let wanted: HashSet<u32> = chunk.iter().copied().collect();
                let selected: Vec<VectorSegmentEntry> = view
                    .segments
                    .iter()
                    .filter(|segment| wanted.contains(&segment.cluster_id))
                    .cloned()
                    .collect();
                let core_selected: Vec<lakesoul_vector::SegmentEntry> = core_entries
                    .iter()
                    .filter(|segment| wanted.contains(&segment.cluster_id))
                    .cloned()
                    .collect();
                // The catalog's cluster replacement requires the complete
                // selection of every rewritten cluster (anchor plus all deltas).
                let selected_clusters: HashSet<u32> =
                    selected.iter().map(|segment| segment.cluster_id).collect();
                if selected_clusters != wanted || selected.len() < 2 {
                    continue;
                }
                let input_bytes = selected
                    .iter()
                    .try_fold(0u64, |total, segment| total.checked_add(segment.file_size))
                    .ok_or_else(|| report!("cluster rewrite byte count overflow"))?;
                if input_bytes > byte_budget {
                    break;
                }
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("cluster rewrite claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                read_views.ensure_valid()?;
                let (rewritten, _bytes) =
                    lakesoul_vector::compaction::repack_compacted_shard(
                        &source,
                        &output,
                        &header,
                        &core_selected,
                        &mutation,
                        view.version,
                    )
                    .await
                    .map_err(|error| report!("local cluster rewrite: {error}"))?;
                if rewritten.len() != selected_clusters.len() {
                    bail!(
                        "local cluster rewrite produced {} segments for {} clusters",
                        rewritten.len(),
                        selected_clusters.len()
                    );
                }
                let mut replacements = to_catalog_segments(&rewritten);
                // Same coverage rule as the catalog: an empty per-segment list
                // means the shard-level source proof covers this publication.
                let coverage = if selected
                    .iter()
                    .any(|segment| segment.data_files.is_empty())
                {
                    Vec::new()
                } else {
                    selected
                        .iter()
                        .flat_map(|segment| segment.data_files.iter().cloned())
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .collect()
                };
                for segment in &mut replacements {
                    // Rewritten rows are re-materialized at the cut revision:
                    // the newest mutation revision no longer masks them.
                    segment.birth_version = view.version;
                    segment.filename = format!("{staging}/{}", segment.filename);
                    segment.data_files = coverage.clone();
                }
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "CLUSTER_REWRITE_COMMIT_TRY prefix={prefix} selected={} clusters={}",
                        selected.len(),
                        selected_clusters.len()
                    );
                }
                let committed = catalog
                    .commit_vector_cluster_replacement(
                        &prefix,
                        VectorRunReplacement {
                            cut: view,
                            cut_lease_id: read_views.lease_id,
                            selected: &selected,
                            replacements: &replacements,
                            staging_prefix: &staging,
                        },
                        claim,
                    )
                    .await?;
                read_views.ensure_valid()?;
                if committed.version <= view.version {
                    bail!("cluster rewrite publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                publications += 1;
                byte_budget = byte_budget.saturating_sub(input_bytes);
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "CLUSTER_REWRITE_RESULT prefix={prefix} clusters={} version={}",
                        selected_clusters.len(),
                        committed.version
                    );
                }
            }
            // A fold published a real same-generation layout for this shard:
            // do not stack a balance/split publication on the same cut here.
            if publications > 0 {
                continue;
            }

            if std::env::var("LAKESOUL_VECTOR_CLUSTER_MERGE")
                .is_ok_and(|value| value == "1")
            {
                let source = IndexStore::new(store.clone(), prefix.clone());
                let header = IndexHeader::deserialize(&view.header)?;
                let mutation = load_state(
                    &source,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
                .await?;
                let selector = read_selector_for_header(&source, &header)
                    .await?
                    .ok_or_else(|| report!("merge requires a selector artifact"))?;
                let rows_per_cluster: BTreeMap<u32, u64> = {
                    let mut map = BTreeMap::new();
                    for segment in &view.segments {
                        *map.entry(segment.cluster_id).or_insert(0) +=
                            u64::from(segment.num_vectors);
                    }
                    map
                };
                // LIRE merges the closest centroid pair; distances are
                // rotation-invariant, so rotated selector centroids are fine.
                let mut best: Option<(f32, u32, u32)> = None;
                for (index, (a, ca)) in selector.iter().enumerate() {
                    if rows_per_cluster.get(a).copied().unwrap_or(0) == 0 {
                        continue;
                    }
                    for (b, cb) in selector.iter().skip(index + 1) {
                        if rows_per_cluster.get(b).copied().unwrap_or(0) == 0 {
                            continue;
                        }
                        let distance: f32 = ca
                            .iter()
                            .zip(cb)
                            .map(|(x, y)| (x - y) * (x - y))
                            .sum();
                        if best.is_none_or(|(current, _, _)| distance < current) {
                            best = Some((distance, *a, *b));
                        }
                    }
                }
                let Some((_, cluster_a, cluster_b)) = best else {
                    continue;
                };
                let merge_ratio = std::env::var("LAKESOUL_VECTOR_MERGE_MAX_RATIO")
                    .ok()
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let total_rows: u64 = rows_per_cluster.values().sum();
                let cluster_count = rows_per_cluster
                    .values()
                    .filter(|rows| **rows > 0)
                    .count();
                if !merge_watermark_allows(
                    rows_per_cluster.get(&cluster_a).copied().unwrap_or(0),
                    rows_per_cluster.get(&cluster_b).copied().unwrap_or(0),
                    total_rows,
                    cluster_count,
                    merge_ratio,
                ) {
                    if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                        println!(
                            "MERGE_SKIP_WATERMARK prefix={prefix} a={cluster_a} b={cluster_b}"
                        );
                    }
                    continue;
                }
                let selected: Vec<VectorSegmentEntry> = view
                    .segments
                    .iter()
                    .filter(|segment| {
                        segment.cluster_id == cluster_a || segment.cluster_id == cluster_b
                    })
                    .cloned()
                    .collect();
                let mut keys = Vec::new();
                for segment in &selected {
                    let data = read_segment_full(&source, &segment.filename).await?;
                    for key in &data.ids {
                        if mutation.is_valid(key, segment.birth_version) {
                            keys.push(key.clone());
                        }
                    }
                }
                if keys.len() < 4 {
                    continue;
                }
                let bucket_name = options
                    .get("fs.s3a.bucket")
                    .cloned()
                    .unwrap_or_default();
                let mut raw = load_raw_vectors_for_keys(
                    &store,
                    &raw_groups[bucket],
                    &bucket_name,
                    &schema,
                    &config.column,
                    config.params.dim,
                    &primary_keys,
                    &keys,
                )
                .await?;
                let mut centroid = vec![0.0f64; config.params.dim];
                for row in &raw {
                    for (value, slot) in row.iter().zip(centroid.iter_mut()) {
                        *slot += f64::from(*value);
                    }
                }
                let inverse = 1.0 / raw.len().max(1) as f64;
                let centroid: Vec<f32> =
                    centroid.iter().map(|value| (value * inverse) as f32).collect();
                let rows: Vec<(lakesoul_vector::IndexKey, Vec<f32>)> =
                    keys.iter().cloned().zip(raw).collect();
                let next_id = view
                    .segments
                    .iter()
                    .map(|segment| segment.cluster_id)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);
                let built = build_cluster_segments(
                    &header,
                    &[(next_id, centroid, rows)],
                )
                .map_err(|error| report!("merge encode: {error}"))?;
                let mut new_selector: Vec<(u32, Vec<f32>)> = selector
                    .iter()
                    .filter(|(cluster, _)| {
                        *cluster != cluster_a && *cluster != cluster_b
                    })
                    .cloned()
                    .collect();
                new_selector.push((next_id, built[0].centroid.clone()));
                let selector_path =
                    write_selector_versioned(&source, &new_selector, header.padded_dim).await?;
                let mut new_header = header.clone();
                new_header.selector_path = Some(selector_path);
                let header_bytes = new_header.serialize();
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("merge claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                let coverage: Vec<String> = selected
                    .iter()
                    .flat_map(|segment| segment.data_files.iter().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut replacements = Vec::with_capacity(1);
                for data in built {
                    let filename = segment_filename(data.cluster_id, 0);
                    let file_size = lakesoul_vector::rabitq::segment::write_segment(
                        &output, &filename, &data, 0,
                    )
                    .await?;
                    replacements.push(VectorSegmentEntry {
                        cluster_id: data.cluster_id,
                        segment_version: 0,
                        filename: format!("{staging}/{filename}"),
                        num_vectors: data.ids.len() as u32,
                        file_size,
                        data_files: coverage.clone(),
                        birth_version: view.version,
                    });
                }
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "MERGE_COMMIT_TRY prefix={prefix} a={cluster_a} b={cluster_b} rows={}",
                        keys.len()
                    );
                }
                let committed = catalog
                    .commit_vector_cluster_layout_replacement(
                        &prefix,
                        VectorClusterLayoutReplacement {
                            cut: view,
                            cut_lease_id: read_views.lease_id,
                            header: &header_bytes,
                            selected: &selected,
                            replacements: &replacements,
                            staging_prefix: &staging,
                        },
                        claim,
                    )
                    .await?;
                read_views.ensure_valid()?;
                if committed.version <= view.version {
                    bail!("merge publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                continue;
            }
            if std::env::var("LAKESOUL_VECTOR_CLUSTER_REBALANCE")
                .is_ok_and(|value| value == "1")
                || balanced_policy_enabled(&table.properties)
            {
                // Balance-aware paired maintenance: split the hot cluster and
                // merge two small clusters in one publication, so nlist stays
                // stable while max/avg tightens toward a rebuild layout.
                let source = IndexStore::new(store.clone(), prefix.clone());
                let header = IndexHeader::deserialize(&view.header)?;
                let mutation = load_state(
                    &source,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
                .await?;
                let selector = read_selector_for_header(&source, &header)
                    .await?
                    .ok_or_else(|| report!("rebalance requires a selector artifact"))?;
                let rows_per_cluster: BTreeMap<u32, u64> = {
                    let mut map = BTreeMap::new();
                    for segment in &view.segments {
                        *map.entry(segment.cluster_id).or_insert(0) +=
                            u64::from(segment.num_vectors);
                    }
                    map
                };
                let live_clusters: Vec<(u32, u64)> = rows_per_cluster
                    .iter()
                    .filter(|(_, rows)| **rows > 0)
                    .map(|(cluster, rows)| (*cluster, *rows))
                    .collect();
                if live_clusters.len() < 4 {
                    continue;
                }
                let total_rows: u64 = live_clusters.iter().map(|(_, rows)| *rows).sum();
                let average = total_rows as f64 / live_clusters.len() as f64;
                let split_threshold = 2.0 * average;
                let merge_threshold = 0.5 * average;
                let hot = live_clusters
                    .iter()
                    .max_by_key(|(_, rows)| *rows)
                    .map(|(cluster, _)| *cluster)
                    .expect("live clusters are non-empty");
                let hot_rows = rows_per_cluster.get(&hot).copied().unwrap_or(0) as f64;
                let mut small: Vec<(u32, u64)> = live_clusters
                    .iter()
                    .filter(|(cluster, _)| *cluster != hot)
                    .copied()
                    .collect();
                small.sort_by_key(|(_, rows)| *rows);
                // General balance invariant: whenever the hot cluster exceeds
                // 2x average, split it and merge the two smallest clusters so
                // nlist stays stable and max/avg strictly shrinks. When no
                // pair is below 0.5x average (e.g. uniform large clusters), the
                // two smallest still merge as long as the result stays within
                // 2x average; otherwise leave the shard to the next cycle.
                let below_half = small.len() >= 2
                    && (small[0].1 as f64) < merge_threshold
                    && (small[1].1 as f64) < merge_threshold;
                let combined = small
                    .get(0)
                    .zip(small.get(1))
                    .map(|(a, b)| a.1 + b.1)
                    .unwrap_or(u64::MAX);
                if hot_rows < split_threshold
                    || small.len() < 2
                    || (!below_half && (combined as f64) > 2.0 * average)
                {
                    continue;
                }
                let selected_ids = vec![hot, small[0].0, small[1].0];
                let selected: Vec<VectorSegmentEntry> = view
                    .segments
                    .iter()
                    .filter(|segment| selected_ids.contains(&segment.cluster_id))
                    .cloned()
                    .collect();
                let bucket_name = options
                    .get("fs.s3a.bucket")
                    .cloned()
                    .unwrap_or_default();
                let mut raw_by_cluster = Vec::new();
                for cluster in &selected_ids {
                    let mut keys = Vec::new();
                    for segment in selected.iter().filter(|s| s.cluster_id == *cluster) {
                        let data = read_segment_full(&source, &segment.filename).await?;
                        for key in &data.ids {
                            if mutation.is_valid(key, segment.birth_version) {
                                keys.push(key.clone());
                            }
                        }
                    }
                    if keys.is_empty() {
                        continue;
                    }
                    let rows = load_raw_vectors_for_keys(
                        &store,
                        &raw_groups[bucket],
                        &bucket_name,
                        &schema,
                        &config.column,
                        config.params.dim,
                        &primary_keys,
                        &keys,
                    )
                    .await?;
                    raw_by_cluster.push((*cluster, keys.into_iter().zip(rows).collect::<Vec<_>>()));
                }
                if raw_by_cluster.len() != 3 {
                    continue;
                }
                let hot_rows_raw = raw_by_cluster
                    .iter()
                    .find(|(cluster, _)| *cluster == hot)
                    .map(|(_, rows)| rows)
                    .expect("hot cluster rows captured");
                if hot_rows_raw.len() < 4 {
                    continue;
                }
                let hot_vectors: Vec<Vec<f32>> =
                    hot_rows_raw.iter().map(|(_, row)| row.clone()).collect();
                let plan = split_cluster(&hot_vectors, 50)
                    .map_err(|error| report!("rebalance split: {error}"))?;
                let mut hot_halves: Vec<Vec<(lakesoul_vector::IndexKey, Vec<f32>)>> =
                    vec![Vec::new(), Vec::new()];
                for (position, (key, row)) in hot_rows_raw.iter().enumerate() {
                    hot_halves[plan.assignment[position] as usize]
                        .push((key.clone(), row.clone()));
                }
                let mut merged_small: Vec<(lakesoul_vector::IndexKey, Vec<f32>)> = Vec::new();
                for (cluster, rows) in raw_by_cluster
                    .iter()
                    .filter(|(cluster, _)| *cluster != hot)
                {
                    let _ = cluster;
                    merged_small.extend(rows.iter().cloned());
                }
                let groups = vec![
                    hot_halves[0].clone(),
                    hot_halves[1].clone(),
                    merged_small,
                ];
                if groups.iter().any(|rows| rows.is_empty()) {
                    continue;
                }
                let next_id = view
                    .segments
                    .iter()
                    .map(|segment| segment.cluster_id)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);
                let specs: Vec<(u32, Vec<f32>, Vec<(lakesoul_vector::IndexKey, Vec<f32>)>)> = groups
                    .into_iter()
                    .enumerate()
                    .map(|(index, rows)| {
                        let mut sum = vec![0.0f64; config.params.dim];
                        for (_, row) in &rows {
                            for (value, slot) in row.iter().zip(sum.iter_mut()) {
                                *slot += f64::from(*value);
                            }
                        }
                        let inv = 1.0 / rows.len() as f64;
                        (
                            next_id + index as u32,
                            sum.iter().map(|value| (value * inv) as f32).collect(),
                            rows,
                        )
                    })
                    .collect();
                let built = build_cluster_segments(&header, &specs)
                    .map_err(|error| report!("rebalance encode: {error}"))?;
                let mut new_selector: Vec<(u32, Vec<f32>)> = selector
                    .iter()
                    .filter(|(cluster, _)| !selected_ids.contains(cluster))
                    .cloned()
                    .collect();
                for data in &built {
                    new_selector.push((data.cluster_id, data.centroid.clone()));
                }
                let selector_path =
                    write_selector_versioned(&source, &new_selector, header.padded_dim).await?;
                let mut new_header = header.clone();
                new_header.selector_path = Some(selector_path);
                let header_bytes = new_header.serialize();
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("rebalance claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                let coverage: Vec<String> = selected
                    .iter()
                    .flat_map(|segment| segment.data_files.iter().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut replacements = Vec::with_capacity(built.len());
                for data in built {
                    let filename = segment_filename(data.cluster_id, 0);
                    let file_size = lakesoul_vector::rabitq::segment::write_segment(
                        &output, &filename, &data, 0,
                    )
                    .await?;
                    replacements.push(VectorSegmentEntry {
                        cluster_id: data.cluster_id,
                        segment_version: 0,
                        filename: format!("{staging}/{filename}"),
                        num_vectors: data.ids.len() as u32,
                        file_size,
                        data_files: coverage.clone(),
                        birth_version: view.version,
                    });
                }
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "REBALANCE_COMMIT_TRY prefix={prefix} hot={hot} hot_rows={} small_a={} rows_a={} small_b={} rows_b={}",
                        hot_rows, small[0].0, small[0].1, small[1].0, small[1].1
                    );
                }
                let committed = catalog
                    .commit_vector_cluster_layout_replacement(
                        &prefix,
                        VectorClusterLayoutReplacement {
                            cut: view,
                            cut_lease_id: read_views.lease_id,
                            header: &header_bytes,
                            selected: &selected,
                            replacements: &replacements,
                            staging_prefix: &staging,
                        },
                        claim,
                    )
                    .await?;
                read_views.ensure_valid()?;
                if committed.version <= view.version {
                    bail!("rebalance publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                continue;
            }
            if std::env::var("LAKESOUL_VECTOR_CLUSTER_REASSIGN")
                .is_ok_and(|value| value == "1")
            {
                // LIRE boundary reassignment: split the hot cluster and let its
                // two new centroids compete with the nearest existing clusters;
                // every affected row is re-encoded under its nearest centroid.
                let source = IndexStore::new(store.clone(), prefix.clone());
                let header = IndexHeader::deserialize(&view.header)?;
                let mutation = load_state(
                    &source,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
                .await?;
                let selector = read_selector_for_header(&source, &header)
                    .await?
                    .ok_or_else(|| report!("reassign requires a selector artifact"))?;
                let rows_per_cluster: BTreeMap<u32, u64> = {
                    let mut map = BTreeMap::new();
                    for segment in &view.segments {
                        *map.entry(segment.cluster_id).or_insert(0) +=
                            u64::from(segment.num_vectors);
                    }
                    map
                };
                let Some((hot, _)) = rows_per_cluster
                    .iter()
                    .max_by_key(|(_, rows)| **rows)
                    .map(|(cluster, rows)| (*cluster, *rows))
                else {
                    continue;
                };
                let hot_centroid = selector
                    .iter()
                    .find(|(cluster, _)| *cluster == hot)
                    .map(|(_, centroid)| centroid.clone())
                    .ok_or_else(|| report!("reassign hot cluster missing from selector"))?;
                let mut neighbors: Vec<(f32, u32, Vec<f32>)> = selector
                    .iter()
                    .filter(|(cluster, _)| {
                        *cluster != hot && rows_per_cluster.get(cluster).copied().unwrap_or(0) > 0
                    })
                    .map(|(cluster, centroid)| {
                        let distance: f32 = centroid
                            .iter()
                            .zip(&hot_centroid)
                            .map(|(x, y)| (x - y) * (x - y))
                            .sum();
                        (distance, *cluster, centroid.clone())
                    })
                    .collect::<Vec<_>>();
                neighbors.sort_by(|a, b| a.0.total_cmp(&b.0));
                let neighbors: Vec<(u32, Vec<f32>)> = neighbors
                    .into_iter()
                    .take(2)
                    .map(|(_, cluster, centroid)| (cluster, centroid))
                    .collect();
                let mut selected_ids = vec![hot];
                selected_ids.extend(neighbors.iter().map(|(cluster, _)| *cluster));
                let selected: Vec<VectorSegmentEntry> = view
                    .segments
                    .iter()
                    .filter(|segment| selected_ids.contains(&segment.cluster_id))
                    .cloned()
                    .collect();
                let bucket_name = options
                    .get("fs.s3a.bucket")
                    .cloned()
                    .unwrap_or_default();
                let mut raw_by_cluster: Vec<(u32, Vec<(lakesoul_vector::IndexKey, Vec<f32>)>)> =
                    Vec::new();
                for cluster in &selected_ids {
                    let mut keys = Vec::new();
                    for segment in selected.iter().filter(|s| s.cluster_id == *cluster) {
                        let data = read_segment_full(&source, &segment.filename).await?;
                        for key in &data.ids {
                            if mutation.is_valid(key, segment.birth_version) {
                                keys.push(key.clone());
                            }
                        }
                    }
                    if keys.is_empty() {
                        continue;
                    }
                    let rows = load_raw_vectors_for_keys(
                        &store,
                        &raw_groups[bucket],
                        &bucket_name,
                        &schema,
                        &config.column,
                        config.params.dim,
                        &primary_keys,
                        &keys,
                    )
                    .await?;
                    raw_by_cluster.push((*cluster, keys.into_iter().zip(rows).collect()));
                }
                let Some(hot_rows) = raw_by_cluster
                    .iter()
                    .find(|(cluster, _)| *cluster == hot)
                    .map(|(_, rows)| rows.clone())
                else {
                    continue;
                };
                if hot_rows.len() < 4 {
                    continue;
                }
                let hot_vectors: Vec<Vec<f32>> =
                    hot_rows.iter().map(|(_, row)| row.clone()).collect();
                let plan = split_cluster(&hot_vectors, 50)
                    .map_err(|error| report!("reassign split: {error}"))?;
                let mut centroids: Vec<Vec<f32>> = plan.centroids.to_vec();
                for (_, rows) in raw_by_cluster.iter().filter(|(cluster, _)| *cluster != hot) {
                    if rows.is_empty() {
                        continue;
                    }
                    let mut mean = vec![0.0f64; config.params.dim];
                    for (_, row) in rows {
                        for (value, slot) in row.iter().zip(mean.iter_mut()) {
                            *slot += f64::from(*value);
                        }
                    }
                    let inv = 1.0 / rows.len() as f64;
                    centroids.push(mean.iter().map(|value| (value * inv) as f32).collect());
                }
                let nearest = |row: &[f32]| -> usize {
                    let mut best = (f32::INFINITY, 0usize);
                    for (index, centroid) in centroids.iter().enumerate() {
                        let distance: f32 = centroid
                            .iter()
                            .zip(row)
                            .map(|(x, y)| (x - y) * (x - y))
                            .sum();
                        if distance < best.0 {
                            best = (distance, index);
                        }
                    }
                    best.1
                };
                let mut groups: Vec<Vec<(lakesoul_vector::IndexKey, Vec<f32>)>> =
                    vec![Vec::new(); centroids.len()];
                for (_, rows) in raw_by_cluster {
                    for (key, row) in rows {
                        let index = nearest(&row);
                        groups[index].push((key, row));
                    }
                }
                groups.retain(|rows| !rows.is_empty());
                if groups.len() < 2 {
                    continue;
                }
                // Keep the shard's cluster count stable: split + boundary
                // reassignment must not inflate nlist, otherwise a fixed
                // nprobe silently loses recall. Merge the closest extra
                // groups until the output count matches the selected count.
                let mean_of = |rows: &[(lakesoul_vector::IndexKey, Vec<f32>)]| -> Vec<f32> {
                    let mut sum = vec![0.0f64; config.params.dim];
                    for (_, row) in rows {
                        for (value, slot) in row.iter().zip(sum.iter_mut()) {
                            *slot += f64::from(*value);
                        }
                    }
                    let inv = 1.0 / rows.len().max(1) as f64;
                    sum.iter().map(|value| (value * inv) as f32).collect()
                };
                let total_affected: usize = groups.iter().map(Vec::len).sum();
                let target_rows =
                    total_affected / groups.len().max(selected_ids.len()).max(1);
                let balance_cap = target_rows.saturating_mul(2).max(1);
                while groups.len() > selected_ids.len() {
                    let means: Vec<Vec<f32>> = groups.iter().map(|rows| mean_of(rows)).collect();
                    let mut best: Option<(f32, usize, usize)> = None;
                    let mut fallback: Option<(f32, usize, usize)> = None;
                    for a in 0..means.len() {
                        for b in a + 1..means.len() {
                            let combined = groups[a].len() + groups[b].len();
                            let distance: f32 = means[a]
                                .iter()
                                .zip(&means[b])
                                .map(|(x, y)| (x - y) * (x - y))
                                .sum();
                            if fallback.is_none_or(|(current, _, _)| distance < current) {
                                fallback = Some((distance, a, b));
                            }
                            if combined <= balance_cap
                                && best.is_none_or(|(current, _, _)| distance < current)
                            {
                                best = Some((distance, a, b));
                            }
                        }
                    }
                    let (_, a, b) = best.or(fallback).expect("at least two groups remain");
                    let moved = groups.remove(b);
                    groups[a].extend(moved);
                }
                let next_id = view
                    .segments
                    .iter()
                    .map(|segment| segment.cluster_id)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);
                let specs: Vec<(u32, Vec<f32>, Vec<(lakesoul_vector::IndexKey, Vec<f32>)>)> = groups
                    .into_iter()
                    .enumerate()
                    .map(|(index, rows)| {
                        let mean = {
                            let mut sum = vec![0.0f64; config.params.dim];
                            for (_, row) in &rows {
                                for (value, slot) in row.iter().zip(sum.iter_mut()) {
                                    *slot += f64::from(*value);
                                }
                            }
                            let inv = 1.0 / rows.len() as f64;
                            sum.iter().map(|value| (value * inv) as f32).collect()
                        };
                        (next_id + index as u32, mean, rows)
                    })
                    .collect();
                let built = build_cluster_segments(&header, &specs)
                    .map_err(|error| report!("reassign encode: {error}"))?;
                let mut new_selector: Vec<(u32, Vec<f32>)> = selector
                    .iter()
                    .filter(|(cluster, _)| !selected_ids.contains(cluster))
                    .cloned()
                    .collect();
                for data in &built {
                    new_selector.push((data.cluster_id, data.centroid.clone()));
                }
                let selector_path =
                    write_selector_versioned(&source, &new_selector, header.padded_dim).await?;
                let mut new_header = header.clone();
                new_header.selector_path = Some(selector_path);
                let header_bytes = new_header.serialize();
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("reassign claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                let coverage: Vec<String> = selected
                    .iter()
                    .flat_map(|segment| segment.data_files.iter().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut replacements = Vec::with_capacity(built.len());
                for data in built {
                    let filename = segment_filename(data.cluster_id, 0);
                    let file_size = lakesoul_vector::rabitq::segment::write_segment(
                        &output, &filename, &data, 0,
                    )
                    .await?;
                    replacements.push(VectorSegmentEntry {
                        cluster_id: data.cluster_id,
                        segment_version: 0,
                        filename: format!("{staging}/{filename}"),
                        num_vectors: data.ids.len() as u32,
                        file_size,
                        data_files: coverage.clone(),
                        birth_version: view.version,
                    });
                }
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "REASSIGN_COMMIT_TRY prefix={prefix} hot={hot} neighbors={} groups={}",
                        neighbors.len(),
                        replacements.len()
                    );
                }
                let committed = catalog
                    .commit_vector_cluster_layout_replacement(
                        &prefix,
                        VectorClusterLayoutReplacement {
                            cut: view,
                            cut_lease_id: read_views.lease_id,
                            header: &header_bytes,
                            selected: &selected,
                            replacements: &replacements,
                            staging_prefix: &staging,
                        },
                        claim,
                    )
                    .await?;
                read_views.ensure_valid()?;
                if committed.version <= view.version {
                    bail!("reassign publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                continue;
            }
            if split_mode {
                // ---- split the largest cluster of this shard ----
                let source = IndexStore::new(store.clone(), prefix.clone());
                let header = IndexHeader::deserialize(&view.header)?;
                let mutation = load_state(
                    &source,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
                .await?;
                let mut sizes: BTreeMap<u32, u64> = BTreeMap::new();
                for segment in &view.segments {
                    *sizes.entry(segment.cluster_id).or_insert(0) +=
                        u64::from(segment.num_vectors);
                }
                let Some((target_cluster, target_rows)) = sizes
                    .iter()
                    .max_by_key(|(_, rows)| **rows)
                    .map(|(cluster, rows)| (*cluster, *rows))
                else {
                    continue;
                };
                // Optional watermark: only split a cluster that is materially
                // larger than the shard average. 0 (default) preserves the
                // explicit split-trigger behaviour.
                let split_ratio = std::env::var("LAKESOUL_VECTOR_SPLIT_MAX_RATIO")
                    .ok()
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let total_rows: u64 = sizes.values().sum();
                if !split_watermark_allows(target_rows, total_rows, sizes.len(), split_ratio) {
                    let average = total_rows as f64 / sizes.len().max(1) as f64;
                    if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                        println!(
                            "SPLIT_SKIP_WATERMARK prefix={prefix} rows={target_rows} avg={average:.1} ratio={split_ratio}"
                        );
                    }
                    continue;
                }
                let selected: Vec<VectorSegmentEntry> = view
                    .segments
                    .iter()
                    .filter(|segment| segment.cluster_id == target_cluster)
                    .cloned()
                    .collect();
                let mut keys = Vec::new();
                let mut raw_rows = Vec::new();
                for segment in &selected {
                    let data = read_segment_full(&source, &segment.filename).await?;
                    for key in &data.ids {
                        if mutation.is_valid(key, segment.birth_version) {
                            keys.push(key.clone());
                        }
                    }
                }
                if keys.len() < 4 {
                    if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                        println!(
                            "SPLIT_SKIP prefix={prefix} cluster={target_cluster} live={}",
                            keys.len()
                        );
                    }
                    continue;
                }
                let vector_field = Arc::new(
                    schema
                        .field_with_name(&config.column)
                        .map_err(|error| report!("split vector column: {error}"))?
                        .clone(),
                );
                let key_types = primary_keys
                    .iter()
                    .map(|key| {
                        schema
                            .field_with_name(key)
                            .map(|field| field.data_type().clone())
                            .map_err(|error| report!("split key column: {error}"))
                    })
                    .collect::<crate::Result<Vec<DataType>>>()?;
                let bucket = bucket;
                let raw_files = &raw_groups[bucket];
                let bucket_name = options
                    .get("fs.s3a.bucket")
                    .cloned()
                    .unwrap_or_default();
                let mut sources = Vec::with_capacity(raw_files.len());
                let mut ranks = Vec::with_capacity(raw_files.len());
                for (rank, raw) in raw_files.iter().enumerate() {
                    let location = if let Some(rest) = raw
                        .strip_prefix("s3://")
                        .or_else(|| raw.strip_prefix("s3a://"))
                    {
                        let path = rest
                            .strip_prefix(&format!("{bucket_name}/"))
                            .unwrap_or(rest);
                        StorePath::from(path)
                    } else {
                        StorePath::from(raw.trim_start_matches("file://").trim_start_matches('/'))
                    };
                    let format = PhysicalFormat::from_extension(location.as_ref())
                        .map_err(|error| report!("split source format: {error}"))?;
                    let source_item = VectorBlockSource::open_cached(
                        Arc::clone(&store),
                        &location,
                        format,
                        &primary_keys,
                        &key_types,
                        &vector_field,
                    )
                    .await
                    .ok_or_else(|| report!("split cannot open source {raw}"))?;
                    sources.push(source_item);
                    ranks.push(rank as u64);
                }
                let keys_for_read = keys.clone();
                let (sources_for_read, ranks_for_read) = (sources, ranks);
                let array = tokio::task::spawn_blocking(move || {
                    take_multi_file_ranked(
                        &sources_for_read,
                        &ranks_for_read,
                        &keys_for_read,
                    )
                })
                .await
                .map_err(|error| report!("split raw-read task failed: {error}"))?
                .ok_or_else(|| report!("split cannot resolve all cluster keys uniquely"))?;
                let list = array
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| report!("split vector column is not FixedSizeList"))?;
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<arrow::array::Float32Array>()
                    .ok_or_else(|| report!("split vector values are not Float32"))?
                    .values();
                let width = config.params.dim;
                if list.len() != keys.len() || list.value_length() as usize != width {
                    bail!("split source rows do not match the index rows");
                }
                for row in 0..list.len() {
                    let start = list.value_offset(row) as usize;
                    raw_rows.push(values[start..start + width].to_vec());
                }
                let plan = split_cluster(&raw_rows, 50)
                    .map_err(|error| report!("split cluster: {error}"))?;
                let mut halves: Vec<Vec<(lakesoul_vector::IndexKey, Vec<f32>)>> =
                    vec![Vec::new(), Vec::new()];
                for (position, key) in keys.iter().enumerate() {
                    halves[plan.assignment[position] as usize]
                        .push((key.clone(), raw_rows[position].clone()));
                }
                let next_id = view
                    .segments
                    .iter()
                    .map(|segment| segment.cluster_id)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);
                let built = build_cluster_segments(
                    &header,
                    &[
                        (next_id, plan.centroids[0].clone(), halves[0].clone()),
                        (next_id + 1, plan.centroids[1].clone(), halves[1].clone()),
                    ],
                )
                .map_err(|error| report!("split encode: {error}"))?;
                let staging = format!(
                    "_builds/{}-{}",
                    claim.lease_token,
                    uuid::Uuid::new_v4().simple()
                );
                if !client
                    .register_index_staging(claim, &prefix, &staging)
                    .await?
                {
                    bail!("split claim expired before staging registration");
                }
                let output = IndexStore::new(
                    store.clone(),
                    format!("{}/{staging}", prefix.trim_end_matches('/')),
                );
                let coverage: Vec<String> = selected
                    .iter()
                    .flat_map(|segment| segment.data_files.iter().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let mut replacements = Vec::with_capacity(2);
                for data in built {
                    let filename = segment_filename(data.cluster_id, 0);
                    let file_size = lakesoul_vector::rabitq::segment::write_segment(
                        &output, &filename, &data, 0,
                    )
                    .await?;
                    replacements.push(VectorSegmentEntry {
                        cluster_id: data.cluster_id,
                        segment_version: 0,
                        filename: format!("{staging}/{filename}"),
                        num_vectors: data.ids.len() as u32,
                        file_size,
                        data_files: coverage.clone(),
                        birth_version: view.version,
                    });
                }
                let mut selector = read_selector_for_header(&source, &header)
                    .await?
                    .ok_or_else(|| report!("split requires a selector artifact"))?;
                selector.retain(|(cluster, _)| *cluster != target_cluster);
                selector.push((next_id, plan.centroids[0].clone()));
                selector.push((next_id + 1, plan.centroids[1].clone()));
                let selector_path = write_selector_versioned(
                    &source,
                    &selector,
                    header.padded_dim,
                )
                .await?;
                let mut new_header = header.clone();
                new_header.selector_path = Some(selector_path);
                let header_bytes = new_header.serialize();
                read_views.ensure_valid()?;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "SPLIT_COMMIT_TRY prefix={prefix} cluster={target_cluster} rows={} new_ids={next_id},{}",
                        keys.len(),
                        next_id + 1
                    );
                }
                let committed = catalog
                    .commit_vector_cluster_layout_replacement(
                        &prefix,
                        VectorClusterLayoutReplacement {
                            cut: view,
                            cut_lease_id: read_views.lease_id,
                            header: &header_bytes,
                            selected: &selected,
                            replacements: &replacements,
                            staging_prefix: &staging,
                        },
                        claim,
                    )
                    .await?;
                read_views.ensure_valid()?;
                if committed.version <= view.version {
                    bail!("split publication was discarded");
                }
                crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
                    &prefix,
                );
                published += 1;
                continue;
            }

        }
    }
    Ok(published)
}

#[cfg(test)]
mod policy_tests {
    use super::{balanced_policy_enabled, split_watermark_allows};

    #[test]
    fn merge_watermark_only_merges_small_clusters() {
        assert!(super::merge_watermark_allows(10, 10, 1_000, 10, 0.5));
        assert!(!super::merge_watermark_allows(200, 10, 1_000, 10, 0.5));
        assert!(super::merge_watermark_allows(200, 10, 1_000, 10, 0.0));
    }

    #[test]
    fn split_watermark_ignores_balanced_shards() {
        assert!(!split_watermark_allows(100, 1_000, 10, 2.0));
        assert!(split_watermark_allows(200, 1_000, 10, 2.0));
        // Ratio 0 keeps the explicit-trigger behaviour.
        assert!(split_watermark_allows(1, 1_000, 10, 0.0));
    }

    #[test]
    fn worker_managed_tables_only_rebuild_on_global_drift() {
        use super::drift_rebuild_required;
        use lakesoul_metadata::index_catalog::ClusterIndexStat;
        // 5 hot clusters out of 1024 with 100x localized drift: the LIRE local
        // rewrite path owns this, so no whole-shard rebuild is required.
        let mut stats: Vec<ClusterIndexStat> = (0..1024)
            .map(|cluster_id| ClusterIndexStat {
                cluster_id,
                base_vectors: 100,
                delta_vectors: 0,
            })
            .collect();
        // 10x drift in 5 clusters, still ~4.9% of the shard's base vectors.
        for cluster in stats.iter_mut().take(5) {
            cluster.delta_vectors = 1_000;
        }
        assert!(!drift_rebuild_required(&stats, 1.0, 0.1, true));
        // Inline tables keep the per-cluster trigger.
        assert!(drift_rebuild_required(&stats, 1.0, 0.1, false));
        // Worker tables still retrain once the whole shard drifted globally.
        for cluster in stats.iter_mut() {
            cluster.delta_vectors = 60;
        }
        assert!(drift_rebuild_required(&stats, 1.0, 0.1, true));
        // Ratio 0 disables the global trigger, matching the management default.
        assert!(!drift_rebuild_required(&stats, 1.0, 0.0, true));
    }

    #[test]
    fn deferred_worker_owns_index_only_for_deferred_tables() {
        use super::deferred_worker_owns_index;
        assert!(deferred_worker_owns_index(
            &serde_json::json!({"vector_index_maintenance": "deferred"})
        ));
        assert!(deferred_worker_owns_index(
            &serde_json::json!({"vector_index_maintenance": "DEFERRED"})
        ));
        assert!(!deferred_worker_owns_index(
            &serde_json::json!({"vector_index_maintenance": "inline"})
        ));
        assert!(!deferred_worker_owns_index(&serde_json::json!({})));
    }

    #[test]
    fn repack_fires_on_version_and_mutation_bounds() {
        use super::{RepackPressure, repack_triggered};
        let quiet = RepackPressure {
            version: 8,
            mutation_records: 8,
        };
        assert!(!repack_triggered(quiet, 8, 8));
        assert!(repack_triggered(
            RepackPressure {
                version: 9,
                ..quiet
            },
            8,
            8
        ));
        assert!(repack_triggered(
            RepackPressure {
                mutation_records: 9,
                ..quiet
            },
            8,
            8
        ));
        // Zero disables a dimension: the production default keeps the version
        // dimension off so merge versions cannot force a rewrite per round.
        assert!(!repack_triggered(
            RepackPressure {
                version: 100,
                mutation_records: 8,
            },
            0,
            8
        ));
        assert!(!repack_triggered(
            RepackPressure {
                version: 100,
                mutation_records: 100,
            },
            0,
            0
        ));
    }

    #[test]
    fn stale_row_ratio_scales_the_retrain_cadence_with_the_dataset() {
        use super::stale_rows_require_retrain;
        // 10% of the live rows changed: retrain.
        assert!(stale_rows_require_retrain(10_001, 100_000, 0.1));
        // Exactly at the ratio does not fire; the comparison is strict so a
        // configured ratio is a floor on the change fraction.
        assert!(!stale_rows_require_retrain(10_000, 100_000, 0.1));
        // The same fraction on a 10x larger shard fires at 10x the row count:
        // the cadence follows the churn fraction, not the absolute row count.
        assert!(stale_rows_require_retrain(100_001, 1_000_000, 0.1));
        assert!(!stale_rows_require_retrain(50_000, 1_000_000, 0.1));
        // A zero ratio disables the trigger (inline tables keep the
        // per-cluster rule).
        assert!(!stale_rows_require_retrain(1_000_000, 1_000, 0.0));
        // An empty shard never retrains.
        assert!(!stale_rows_require_retrain(0, 0, 0.1));
    }

    #[test]
    fn local_rewrite_folds_every_dirty_cluster_in_delta_order() {
        use super::local_rewrite_targets;
        use lakesoul_metadata::index_catalog::ClusterIndexStat;
        let stat = |cluster_id: u32, base: usize, delta: usize| ClusterIndexStat {
            cluster_id,
            base_vectors: base,
            delta_vectors: delta,
        };
        // Only clusters with delta postings are rewritten; a larger delta is
        // folded first so a bounded pass addresses the most expensive clusters.
        let stats = vec![
            stat(7, 40, 0),
            stat(3, 40, 5),
            stat(9, 40, 80),
            stat(1, 40, 0),
        ];
        assert_eq!(local_rewrite_targets(&stats), vec![9, 3]);
        assert!(local_rewrite_targets(&[stat(1, 40, 0), stat(2, 40, 0)]).is_empty());
    }

    #[test]
    fn explicit_scalar_policy_survives_string_property_roundtrip() {
        let native_properties = std::collections::HashMap::from([
            ("file_format".to_owned(), "vortex".to_owned()),
            ("index_maintenance".to_owned(), "deferred".to_owned()),
            ("vector_maintenance_mode".to_owned(), "balanced".to_owned()),
        ]);
        let stored = serde_json::to_string(&native_properties).unwrap();
        assert!(balanced_policy_enabled(&stored));
        assert!(balanced_policy_enabled(
            r#"{"vector_maintenance":{"mode":"balanced"}}"#
        ));
    }

    #[test]
    fn absent_invalid_and_string_encoded_legacy_policies_stay_disabled() {
        for raw in [
            r#"{}"#,
            r#"{"vector_maintenance":"balanced"}"#,
            r#"{"vector_maintenance":"{mode=balanced}"}"#,
            r#"{"vector_maintenance":"{\"mode\":\"balanced\"}"}"#,
            r#"{"vector_maintenance_mode":true}"#,
            r#"{"vector_maintenance_mode":"unknown"}"#,
            r#"{"vector_maintenance_mode":"legacy","vector_maintenance":{"mode":"balanced"}}"#,
        ] {
            assert!(!balanced_policy_enabled(raw), "{raw}");
        }
    }
}

#[cfg(test)]
mod admission_tests {
    use super::{InlineAdmission, admission_from_properties, lag_window_exceeded};
    use serde_json::json;

    #[test]
    fn property_policy_defaults_to_inline() {
        assert!(matches!(
            admission_from_properties(&json!({})),
            InlineAdmission::Always
        ));
        assert!(matches!(
            admission_from_properties(&json!({"vector_inline_admission": {}})),
            InlineAdmission::Always
        ));
        assert!(matches!(
            admission_from_properties(
                &json!({"vector_inline_admission": {"mode": "lag"}})
            ),
            InlineAdmission::Always
        ));
        assert!(matches!(
            admission_from_properties(
                &json!({"vector_inline_admission": {"mode": "lag", "max_index_lag_ms": 0}})
            ),
            InlineAdmission::Always
        ));
    }

    #[test]
    fn property_policy_parses_modes() {
        assert!(matches!(
            admission_from_properties(
                &json!({"vector_inline_admission": {"mode": "defer"}})
            ),
            InlineAdmission::DeferAll
        ));
        match admission_from_properties(
            &json!({"vector_inline_admission": {"mode": "lag", "max_index_lag_ms": 2500}}),
        ) {
            InlineAdmission::LagBound(max) => {
                assert_eq!(max, std::time::Duration::from_millis(2500))
            }
            _ => panic!("expected a lag bound"),
        }
    }

    #[test]
    fn lag_window_expires_and_restarts() {
        let key = ("table".to_string(), "part=1".to_string());
        let mut state = std::collections::HashMap::new();
        let start = std::time::Instant::now();
        assert!(!lag_window_exceeded(
            &mut state,
            key.clone(),
            start,
            std::time::Duration::from_secs(60)
        ));
        // The window is anchored at the first deferral, not at the latest call.
        assert!(!lag_window_exceeded(
            &mut state,
            key.clone(),
            start + std::time::Duration::from_millis(10),
            std::time::Duration::from_secs(60)
        ));
        assert!(lag_window_exceeded(
            &mut state,
            key.clone(),
            start + std::time::Duration::from_secs(61),
            std::time::Duration::from_secs(60)
        ));
        // Serving the partition clears the anchor, so the next burst starts
        // a fresh window instead of claiming on every write.
        state.remove(&key);
        let fresh = start + std::time::Duration::from_secs(62);
        assert!(!lag_window_exceeded(
            &mut state,
            key.clone(),
            fresh,
            std::time::Duration::from_secs(60)
        ));
        assert!(lag_window_exceeded(
            &mut state,
            key,
            fresh + std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(60)
        ));
    }
}
