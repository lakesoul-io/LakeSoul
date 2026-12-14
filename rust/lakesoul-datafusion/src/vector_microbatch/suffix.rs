// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Partition-local append evidence for the explicitly enabled microbatch path.

use super::{
    BTreeMap, ESTIMATION_TIME, HashMap, Instant, MAX_CANDIDATES, MAX_PENDING_FILES,
    MAX_SNAPSHOTS, MetaDataClientRef, TableInfo, Value, VectorMicrobatchCandidate,
    VectorMicrobatchEstimate, VectorMicrobatchPolicy, balanced_visibility_supported,
    canonical_index_prefix, canonical_source_path, estimate_file_totals,
    source_file_bucket, source_index_epoch, timeout_at, unknown, usable_delta_header,
    vector_microbatch_definition,
};
use lakesoul_common::IndexKind;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_metadata::maintenance::MaintenanceActions;

use crate::vector_index::{
    parse_vector_index_from_table_properties, validate_vector_index_configs,
};

const MAX_BUCKETS: u32 = 16;
const MAX_HEAD_BYTES: u64 = 1024 * 1024;
const MAX_PROOF_BYTES: u64 = 256 * 1024;

/// Return only advisory statistics. Unsupported or moved metadata, a partial
/// file, and any budget failure retain the worker's immediate-claim behavior.
pub async fn estimate_candidates_with_bounded_suffix(
    client: &MetaDataClientRef,
    options: &HashMap<String, String>,
    candidates: &[VectorMicrobatchCandidate],
    policy: &VectorMicrobatchPolicy,
) -> Vec<VectorMicrobatchEstimate> {
    if candidates.len() > MAX_CANDIDATES {
        return Vec::new();
    }
    let mut estimates = candidates.iter().map(unknown).collect::<Vec<_>>();
    if policy.min_rows.is_none() && policy.min_bytes.is_none() {
        return estimates;
    }
    let deadline = Instant::now() + ESTIMATION_TIME;
    for (candidate, estimate) in candidates
        .iter()
        .zip(&mut estimates)
        .filter(|(candidate, _)| {
            candidate
                .status
                .requested_actions
                .contains(MaintenanceActions::INDEX_CATCHUP)
                && candidate.definition.is_object()
        })
        .take(MAX_SNAPSHOTS)
    {
        if Instant::now() >= deadline {
            break;
        }
        if let Ok(Some((rows, bytes))) = timeout_at(
            deadline,
            estimate_suffix(client, options, candidate, policy),
        )
        .await
        {
            estimate.pending_rows = rows;
            estimate.pending_bytes = Some(bytes);
        }
    }
    estimates
}

#[allow(clippy::chunks_exact_to_as_chunks)]
fn table_from_definition(definition: &Value) -> Option<TableInfo> {
    let text = |key| definition.get(key)?.as_str();
    let ipc = text("table_schema_arrow_ipc")?.as_bytes();
    if ipc.len() > 64 * 1024 || !ipc.len().is_multiple_of(2) {
        return None;
    }
    let ipc = ipc
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect::<Option<Vec<_>>>()?;
    let table = TableInfo {
        table_id: text("table_id")?.into(),
        table_name: text("table_name")?.into(),
        table_namespace: text("table_namespace")?.into(),
        table_path: text("table_path")?.into(),
        table_schema: text("table_schema")?.into(),
        table_schema_arrow_ipc: ipc,
        table_schema_arrow_ipc_json_hash: text("table_schema_arrow_ipc_json_hash")?
            .into(),
        partitions: text("partitions")?.into(),
        domain: text("domain")?.into(),
        creator: text("creator")?.into(),
        properties: definition.get("properties")?.to_string(),
        ..Default::default()
    };
    (vector_microbatch_definition(&table).ok()? == *definition).then_some(table)
}

async fn estimate_suffix(
    client: &MetaDataClientRef,
    options: &HashMap<String, String>,
    candidate: &VectorMicrobatchCandidate,
    policy: &VectorMicrobatchPolicy,
) -> Option<(Option<u64>, u64)> {
    let status = &candidate.status;
    let table = table_from_definition(&candidate.definition)?;
    let root = canonical_source_path(&table.table_path).ok()?;
    let root = root.trim_end_matches('/');
    let properties = candidate.definition.get("properties")?;
    if table.table_id != status.table_id
        || candidate.current_source_version != Some(status.desired_source_version)
        || candidate.current_index_epoch != Some(status.desired_index_epoch)
        || source_index_epoch(properties).ok()? != status.desired_index_epoch
        || !balanced_visibility_supported(&table.properties)
        || !root.starts_with('/')
        || root.contains('%')
        || properties.get("file_format")?.as_str()? != "vortex"
    {
        return None;
    }
    let buckets = properties.get("hashBucketNum")?;
    let buckets = if let Some(value) = buckets.as_str() {
        value.parse::<u32>().ok()?
    } else {
        u32::try_from(buckets.as_u64()?).ok()?
    };
    if !(1..=MAX_BUCKETS).contains(&buckets) {
        return None;
    }
    let configs = parse_vector_index_from_table_properties(&table.properties).ok()?;
    let [table_config] = configs.as_slice() else {
        return None;
    };
    let config = table_config.to_vector_index_config().ok()?;
    let keys = table
        .partitions
        .split_once(';')?
        .1
        .split(',')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if keys.iter().any(String::is_empty) {
        return None;
    }
    let schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )
    .ok()?;
    validate_vector_index_configs(&configs, &schema, &keys).ok()?;
    let key_kind = KeyCodec::new(KeyLayout::from_schema(&schema, &keys).ok()?)
        .ok()?
        .kind_hash();
    let schema_identity = if table.table_schema_arrow_ipc_json_hash.is_empty() {
        serde_json::to_string(&serde_json::from_str::<Value>(&table.table_schema).ok()?)
            .ok()?
    } else {
        table.table_schema_arrow_ipc_json_hash.clone()
    };
    let catalog = client.vector_index_catalog();
    let source = catalog.source_store().await;
    let mut cids = Vec::with_capacity(buckets as usize);
    for bucket in 0..buckets {
        let prefix = canonical_index_prefix(
            &table.table_path,
            &status.partition_desc,
            bucket,
            IndexKind::Vector,
            &config.column_name,
        )
        .ok()?;
        let view = catalog
            .resolve_vector_primary_bounded(&prefix, 4096, MAX_HEAD_BYTES)
            .await
            .ok()??;
        let header = usable_delta_header(&view.header, &view.segments)?;
        if header.key_kind != key_kind
            || header.dim != config.dim
            || header.metric != config.metric
            || header.total_bits != config.total_bits
            || header.rotator_type != config.rotator_type
        {
            return None;
        }
        let old = source
            .lookup_bounded(view.commit_id, MAX_PROOF_BYTES)
            .await
            .ok()??;
        if !old.visibility_complete
            || old.table_id != table.table_id
            || old.table_path != root
            || old.partition_desc != status.partition_desc
            || old.column != config.column_name
            || old.bucket_id != bucket
            || old.index_epoch != status.desired_index_epoch
            || old.schema_identity != schema_identity
            || old.schema.table_schema != table.table_schema
            || old.schema.partition_spec != table.partitions
            || old.schema.arrow_ipc != table.table_schema_arrow_ipc
            || old.schema.arrow_ipc_json_hash != table.table_schema_arrow_ipc_json_hash
            || lakesoul_metadata::index_source::stable_table_properties(
                &old.table_properties,
            ) != lakesoul_metadata::index_source::stable_table_properties(properties)
        {
            return None;
        }
        cids.push(view.commit_id);
    }
    // The coherent read below rechecks these exact heads and the Native file
    // precedence; the earlier catalog reads do not establish a usable suffix.
    let files = client
        .vector_microbatch_suffix(candidate, &cids)
        .await
        .ok()??;
    if files.len() > MAX_PENDING_FILES {
        return None;
    }
    let file_prefix = format!("{root}/");
    let mut pending = BTreeMap::new();
    for file in files {
        let path = canonical_source_path(&file.path).ok()?;
        let fields = file.file_exist_cols.split(',').collect::<Vec<_>>();
        if path != file.path
            || !path.starts_with(&file_prefix)
            || !path.ends_with(".vortex")
            || path.contains('%')
            || source_file_bucket(&path).ok()? >= buckets
            || !fields.contains(&config.column_name.as_str())
            || keys.iter().any(|key| !fields.contains(&key.as_str()))
        {
            return None;
        }
        let bytes = u64::try_from(file.size).ok().filter(|bytes| *bytes > 0)?;
        if pending.insert(path, bytes).is_some() {
            return None;
        }
    }
    estimate_file_totals(options, &table, pending, policy).await
}
