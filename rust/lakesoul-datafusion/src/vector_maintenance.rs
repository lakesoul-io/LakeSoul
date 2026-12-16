// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Verified vector upkeep from one coherent, leased source/index snapshot.
//! Publication is per shard; conflicts require a fresh invocation. This module
//! deliberately performs no consolidation, garbage collection, or epoch bumps.

use std::collections::{BTreeMap, HashMap};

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
    IndexSourceCapture, IndexSourceSnapshot, IndexSourceStore, canonical_source_path,
    source_file_bucket,
};
use lakesoul_vector::rabitq::segment::IndexHeader;
use lakesoul_vector::vector_commit::commit_vector_build_with_source;
use rootcause::{bail, report};

use crate::index::store_for_files;
use crate::vector_index::{
    VECTOR_INDEX_EPOCH_KEY, parse_vector_index_from_table_properties, shard_delta_ratio,
    validate_vector_index_configs,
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

/// Whether automatic vector maintenance owns this table.
///
/// Declaring a non-empty `vector_index_columns` enables it by default;
/// `index_maintenance = off` is the only table-level opt-out. The removed
/// legacy policy fields are still tolerated here so old test fixtures and
/// in-flight metadata rows keep their previous meaning; new tables never write
/// them and the SQL/CLI create paths reject them.
pub fn balanced_policy_enabled(properties: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(properties) else {
        return false;
    };
    if value
        .get("index_maintenance")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("off"))
    {
        return false;
    }
    // Declaring a vector index enables automatic background maintenance by
    // default; no deferred/balanced property is required. The legacy policy
    // fields remain accepted only for old test fixtures and are not written by
    // the current table-creation path.
    let has_vector = value
        .get("vector_index_columns")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|raw| {
            let trimmed = raw.trim();
            !trimmed.is_empty() && trimmed != "[]"
        });
    if has_vector {
        return true;
    }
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

/// Best-effort vector catch-up limited to a set of partitions.  The write path
/// never calls this (vector maintenance is deferred-only); tests and scoped
/// operators use it to drain particular partitions without running the full
/// worker loop.  An already-owned partition stays queued; this never waits on
/// another builder.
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
    let owner = format!("catchup-vector-{}", uuid::Uuid::new_v4().simple());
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
            tracing::debug!(table_id, partition = %part, "vector catch-up left to the independent worker");
            report.noop += 1;
            continue;
        };
        if !client.prune_vector_maintenance_progress(&claim, 32).await? {
            bail!("scoped vector catch-up claim expired before build");
        }
        let heartbeat = async {
            loop {
                tokio::time::sleep(Duration::from_secs(40)).await;
                if !client
                    .heartbeat_maintenance(&claim, Duration::from_secs(120))
                    .await?
                {
                    return Err(report!(
                        "scoped vector catch-up lost its publication lease"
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
                    bail!("scoped vector catch-up completion was fenced");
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
    // enough even when the effective default reads as available (tables
    // written before the availability flag existed): publication would then
    // record epoch N and the post-publication marker would write the flag and
    // bump the epoch to N+1, immediately staling the fresh proof.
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
    #[allow(clippy::type_complexity)]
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
            // CDC visibility must be proven by a CDC-aware base proof; a
            // missing/old proof means catch-up must rebuild from the complete
            // MOR snapshot instead of appending a delta.
            let cdc_column = table_cdc_column(&properties);
            let cdc_aware_base = old
                .as_ref()
                .is_some_and(|proof| proof.cdc_visibility_complete);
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
            let builder = |files: Vec<String>,
                           cdc_filter_deletes: bool|
             -> crate::Result<VectorShardIndexBuilder> {
                let mut builder = VectorShardIndexBuilder::new(
                    store.clone(),
                    config.clone(),
                    files,
                    primary_keys.to_vec(),
                    store_options.clone().into(),
                    None,
                )
                .with_index_prefix(prefix.clone());
                if let Some(cdc_column) = &cdc_column {
                    // Full rebuilds read the native MOR/CDC-visible rows;
                    // incremental deltas read raw events and convert delete
                    // rows into mutation masks in the builder.
                    builder =
                        builder.with_cdc_column(cdc_column.clone(), cdc_filter_deletes);
                }
                Ok(if let Some(staging) = &staging {
                    builder.with_output_subprefix(staging.clone())?
                } else {
                    builder
                })
            };
            let build_started = std::time::Instant::now();
            let mut mode = CommitMode::Rebuild;
            let mut built = None;
            // Apply the drift policy on catch-up. Background catch-up used to
            // append deltas forever, so an incrementally loaded index kept its
            // first commit's centroids and its probe quality decayed with every
            // commit (large for InnerProduct at 200+ dimensions). Once any
            // cluster's delta/base ratio passes the configured threshold,
            // retrain from the complete captured shard snapshot instead of
            // appending another delta.
            // Localized drift (a few hot clusters) is the LIRE local-rewrite
            // trigger: the CONSOLIDATE phase of the same worker claim rewrites
            // those clusters in place. Retraining every centroid is only needed
            // when drift is global, which the shard-level delta ratio measures.
            // A balanced worker table (deferred index maintenance with the
            // shard-level ratio configured) therefore rebuilds on the shard
            // ratio only; other tables keep the per-cluster ratio.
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
                        let shard_store = IndexStore::new(store.clone(), prefix.clone());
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
            let cdc_requires_rebuild = cdc_column.is_some() && !cdc_aware_base;
            let should_rebuild = cdc_requires_rebuild
                || (config.rebuild_mode.eq_ignore_ascii_case("auto")
                    && (stale_retrain
                        || base.is_some_and(|view| {
                            drift_rebuild_required(
                                &view.cluster_stats(),
                                config.max_delta_ratio,
                                table_config.management.shard_max_delta_ratio,
                                local_maintenance,
                            )
                        })));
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
                    if let Some(age) = age
                        && age < min_interval
                    {
                        if std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_some() {
                            println!(
                                "VECTOR_CATCHUP_THROTTLED bucket={bucket_id} age_ms={age} min_interval_ms={min_interval}"
                            );
                        }
                        continue;
                    }
                }
                read_views.ensure_valid()?;
                let delta = builder(raw_files[start..].to_vec(), false)?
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
                    let rebuild = builder(raw_files.clone(), true)?;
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
                    segment.data_files = proof
                        .source_files
                        .iter()
                        .map(|file| file.path.clone())
                        .collect();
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
    if report.published + report.rebuilt + report.delta > 0
        && let Some(current) = client.get_table_info_by_table_id(table_id).await?
    {
        crate::vector_index::mark_vector_index_available_for_table(
            client, &current, true,
        )
        .await?;
    }
    Ok(report)
}

pub(crate) fn proof_allows_delta(
    old: &IndexSourceSnapshot,
    current: &IndexSourceSnapshot,
) -> bool {
    current.allows_delta_from(old)
}

/// Whether the whole-shard drift rebuild must run.
///
/// Balanced worker tables delegate localized drift to the local rewrite phase
/// and only retrain when the shard-level delta ratio says the drift is global.
/// Tables without that policy keep the per-cluster trigger.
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
/// files, so the durable worker owns catch-up and local layout rewrites.
fn deferred_worker_owns_index(properties: &serde_json::Value) -> bool {
    if properties
        .get("index_maintenance")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("off"))
    {
        return false;
    }
    let has_vector = properties
        .get("vector_index_columns")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|raw| {
            let trimmed = raw.trim();
            !trimmed.is_empty() && trimmed != "[]"
        });
    has_vector
        || properties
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
    // CDC tables are first-class: tombstones and versions are resolved by the
    // CDC-aware builder and reflected in the mutation sidecar. Only reject
    // malformed property shapes; never refuse a valid CDC table.
    match properties.get("use_cdc") {
        None | Some(serde_json::Value::Bool(_)) => {}
        Some(serde_json::Value::String(value))
            if value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("false") => {}
        Some(_) => bail!("unknown use_cdc value; refusing vector source proof"),
    }
    match properties.get("lakesoul_cdc_change_column") {
        None => {}
        Some(serde_json::Value::String(_)) => {}
        Some(_) => bail!("unknown CDC change column; refusing vector source proof"),
    }
    Ok(())
}

/// CDC change column name used by the vector builder, matching the native
/// default when `use_cdc` is enabled without an explicit column property.
pub(crate) fn table_cdc_column(properties: &serde_json::Value) -> Option<String> {
    lakesoul_metadata::index_source::table_cdc_column(properties)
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
/// Delete selector objects that are no longer referenced by any commit header
/// of one shard. Selectors are content-addressed and immutable; a selector is
/// retained while any catalog commit (including older generations awaiting
/// reader-pin expiry) still names it, so pinned readers never lose their
/// artifact.
///
/// Every selector deletion is registered in the vector GC registry as a
/// retired+deleted tombstone in the same call. Without a provisioned registry
/// the sweep defers instead of deleting unregistered objects.
pub(crate) async fn cleanup_unreferenced_selectors(
    client: &MetaDataClient,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    index_prefix: &str,
    keep_generations: u64,
    grace_seconds: u64,
    owner: &lakesoul_metadata::index_catalog::VectorGcAdmissionOwner,
) -> crate::Result<usize> {
    use futures::StreamExt as _;
    use lakesoul_vector::rabitq::segment::IndexHeader;
    use object_store::ObjectStoreExt as _;

    let catalog = client.vector_index_catalog();
    if !catalog.vector_gc_registry_ready().await? {
        return Ok(0);
    }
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
        let expired =
            (generation as u64) < cutoff && superseded.is_some_and(|at| at <= deadline);
        if expired {
            continue;
        }
        if let Ok(header) = IndexHeader::deserialize(&header)
            && let Some(path) = header.selector_path
        {
            referenced.insert(path);
        }
    }
    let directory = object_store::path::Path::from(format!(
        "{}/_selectors",
        index_prefix.trim_end_matches('/')
    ));
    let mut stream = store.list(Some(&directory));
    let mut removed: Vec<(String, u64)> = Vec::new();
    let trimmed = index_prefix.trim_end_matches('/');
    let full_prefix = format!("{trimmed}/");
    while let Some(item) = stream.next().await {
        let meta = item?;
        let key = meta.location.to_string();
        let relative = key
            .strip_prefix(&full_prefix)
            .or_else(|| key.strip_prefix(trimmed.trim_start_matches('/')))
            .map(|rest| rest.trim_start_matches('/').to_owned())
            .ok_or_else(|| {
                report!(
                    "selector object {key} is outside its shard prefix {index_prefix}"
                )
            })?;
        if referenced.contains(&relative) {
            continue;
        }
        match store.delete(&meta.location).await {
            Ok(()) => removed.push((relative, meta.size)),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    if !removed.is_empty() {
        catalog
            .record_deleted_vector_objects(index_prefix, Some(owner), &removed)
            .await?;
    }
    Ok(removed.len())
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
    use lakesoul_vector::rabitq::segment::IndexStore;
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

#[cfg(test)]
mod policy_tests {
    use super::balanced_policy_enabled;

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
        // Tables without the balanced policy keep the per-cluster trigger.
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
        assert!(!deferred_worker_owns_index(&serde_json::json!({})));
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
        // A zero ratio disables the trigger (non-balanced tables keep the
        // per-cluster rule).
        assert!(!stale_rows_require_retrain(1_000_000, 1_000, 0.0));
        // An empty shard never retrains.
        assert!(!stale_rows_require_retrain(0, 0, 0.1));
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
