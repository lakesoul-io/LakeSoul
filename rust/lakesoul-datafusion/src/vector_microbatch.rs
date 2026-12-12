// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Scheduling evidence for the explicitly enabled vector microbatch worker.
//!
//! Estimates never establish visibility or replace the builder's leased source
//! proof. Unknown or out-of-budget evidence leaves both counts unknown, causing
//! immediate normal execution. Rows are physical pending input records, not
//! distinct/latest PKs; bytes are encoded file bytes, not decoded workspace.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use lakesoul_common::IndexKind;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_io::vector::microbatch::read_vortex_input_rows;
use lakesoul_metadata::maintenance::{
    VectorMicrobatchCandidate, VectorMicrobatchEstimate, VectorMicrobatchPolicy,
    vector_microbatch_definition,
};
use lakesoul_metadata::{MetaDataClientRef, VectorBatchMetadata};
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_vector::rabitq::segment::IndexHeader;
use object_store::path::Path;
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

use crate::index::store_for_files;
use crate::vector_index::{
    parse_vector_index_from_table_properties, validate_vector_index_configs,
};
use crate::vector_maintenance::{
    balanced_visibility_supported, proof_allows_delta, source_index_epoch,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path, source_file_bucket,
};

mod suffix;

pub use suffix::estimate_candidates_with_bounded_suffix;

const MAX_CANDIDATES: usize = 256;
const MAX_SNAPSHOTS: usize = 8;
const MAX_SOURCE_FILES: usize = 256;
const MAX_PENDING_FILES: usize = 32;
const MAX_METADATA_BYTES: u64 = 512 * 1024;
const ESTIMATION_TIME: Duration = Duration::from_secs(1);

fn unknown(candidate: &VectorMicrobatchCandidate) -> VectorMicrobatchEstimate {
    VectorMicrobatchEstimate {
        table_id: candidate.status.table_id.clone(),
        partition_desc: candidate.status.partition_desc.clone(),
        source_version: candidate
            .current_source_version
            .unwrap_or(candidate.status.desired_source_version),
        index_epoch: candidate
            .current_index_epoch
            .unwrap_or(candidate.status.desired_index_epoch),
        definition: candidate.definition.clone(),
        pending_rows: None,
        pending_bytes: None,
    }
}

/// Called only for an enabled policy. The disabled worker never enters here.
/// A total deadline bounds optional metadata work; this contains no publication
/// future or write. It does not claim a bound on the native metadata API's wire
/// allocations, nor reinterpret a read-estimate limit as a process RSS budget.
pub async fn estimate_candidates(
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
        // Time-only batching needs no file listing, proof lookup, store, or stats.
        return estimates;
    }
    let deadline = Instant::now() + ESTIMATION_TIME;
    let mut snapshots = HashMap::<String, Option<Arc<VectorBatchMetadata>>>::new();
    for (candidate, estimate) in candidates.iter().zip(&mut estimates) {
        if Instant::now() >= deadline
            || candidate.definition.is_null()
            || !candidate.status.requested_actions.contains(
                lakesoul_metadata::maintenance::MaintenanceActions::INDEX_CATCHUP,
            )
        {
            continue;
        }
        if !snapshots.contains_key(&candidate.status.table_id) {
            if snapshots.len() >= MAX_SNAPSHOTS {
                continue;
            }
            let snapshot = match timeout_at(
                deadline,
                client.vector_batch_metadata(&candidate.status.table_id),
            )
            .await
            {
                Ok(Ok(Some(value))) => Some(Arc::new(value)),
                _ => None,
            };
            snapshots.insert(candidate.status.table_id.clone(), snapshot);
        }
        let Some(Some(snapshot)) = snapshots.get(&candidate.status.table_id) else {
            continue;
        };
        if let Ok(Some((rows, bytes))) = timeout_at(
            deadline,
            estimate_snapshot(client, options, candidate, snapshot, policy),
        )
        .await
        {
            estimate.pending_rows = rows;
            estimate.pending_bytes = Some(bytes);
        }
    }
    estimates
}

async fn estimate_snapshot(
    client: &MetaDataClientRef,
    options: &HashMap<String, String>,
    candidate: &VectorMicrobatchCandidate,
    snapshot: &VectorBatchMetadata,
    policy: &VectorMicrobatchPolicy,
) -> Option<(Option<u64>, u64)> {
    let table = &snapshot.table_info;
    if table.table_id != candidate.status.table_id
        || vector_microbatch_definition(table).ok()? != candidate.definition
        || !balanced_visibility_supported(&table.properties)
        || snapshot.data_files.len() > MAX_SOURCE_FILES
    {
        return None;
    }
    let part = snapshot
        .partitions
        .iter()
        .find(|part| part.partition_desc == candidate.status.partition_desc)?;
    if Some(part.version) != candidate.current_source_version
        || candidate.status.desired_source_version != part.version
    {
        return None;
    }
    let properties: Value = serde_json::from_str(&table.properties).ok()?;
    let epoch = source_index_epoch(&properties).ok()?;
    if candidate.current_index_epoch != Some(epoch)
        || candidate.status.desired_index_epoch != epoch
    {
        return None;
    }
    let configs = parse_vector_index_from_table_properties(&table.properties).ok()?;
    if configs.is_empty() || configs.len() > 8 {
        return None;
    }
    let keys = table
        .partitions
        .split_once(';')?
        .1
        .split(',')
        .collect::<Vec<_>>();
    if keys.is_empty() || keys.iter().any(|key| key.is_empty()) {
        return None;
    }
    let primary_keys = keys.iter().map(|key| (*key).to_owned()).collect::<Vec<_>>();
    let schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )
    .ok()?;
    validate_vector_index_configs(&configs, &schema, &primary_keys).ok()?;
    let key_kind = KeyCodec::new(KeyLayout::from_schema(&schema, &primary_keys).ok()?)
        .ok()?
        .kind_hash();
    let schema_identity = if table.table_schema_arrow_ipc_json_hash.is_empty() {
        serde_json::to_string(&serde_json::from_str::<Value>(&table.table_schema).ok()?)
            .ok()?
    } else {
        table.table_schema_arrow_ipc_json_hash.clone()
    };
    let mut groups = BTreeMap::<u32, Vec<_>>::new();
    for file in &snapshot.data_files {
        if file.partition_desc != candidate.status.partition_desc {
            continue;
        }
        let path = canonical_source_path(&file.path).ok()?;
        let bucket = source_file_bucket(&path).ok()?;
        groups.entry(bucket).or_default().push((file, path));
    }
    if groups.is_empty() {
        return None;
    }
    let source = client.vector_index_catalog().source_store().await;
    let mut pending = BTreeMap::<String, u64>::new();
    for table_config in configs {
        let config = table_config.to_vector_index_config().ok()?;
        for (bucket, files) in &groups {
            let prefix = canonical_index_prefix(
                &table.table_path,
                &candidate.status.partition_desc,
                *bucket,
                IndexKind::Vector,
                &config.column_name,
            )
            .ok()?;
            let view = snapshot.index_views.get(&prefix)?;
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
                .lookup_bounded(view.commit_id, 256 * 1024)
                .await
                .ok()??;
            let head = source.head_token(&prefix).await.ok()??;
            if head.commit_id != view.commit_id || !head.table_guard_current {
                return None;
            }
            let paths = files
                .iter()
                .map(|(_, path)| path.clone())
                .collect::<Vec<_>>();
            let current = IndexSourceSnapshot::capture(
                snapshot,
                &paths,
                IndexSourceCapture {
                    partition_desc: candidate.status.partition_desc.clone(),
                    column: config.column_name.clone(),
                    bucket_id: *bucket,
                    index_epoch: epoch,
                    schema_identity: schema_identity.clone(),
                    codebook_id: old.codebook_id.clone(),
                    visibility_complete: true,
                },
            )
            .ok()?;
            if !proof_allows_delta(&old, &current) {
                return None;
            }
            for (file, path) in &files[old.source_files.len()..] {
                // A partial update needs the original full MOR path, whose input
                // is not represented by just this suffix. Do not delay it using
                // an undercounted scheduling estimate. Explicit NULL is present.
                let fields = file.file_exist_cols.split(',').collect::<Vec<_>>();
                if !fields.contains(&config.column_name.as_str())
                    || keys.iter().any(|key| !fields.contains(key))
                {
                    return None;
                }
                let bytes = u64::try_from(file.size).ok().filter(|bytes| *bytes > 0)?;
                if let Some(previous) = pending.insert(path.clone(), bytes)
                    && previous != bytes
                {
                    return None;
                }
                if pending.len() > MAX_PENDING_FILES {
                    return None;
                }
            }
        }
    }
    estimate_file_totals(options, table, pending, policy).await
}

async fn estimate_file_totals(
    options: &HashMap<String, String>,
    table: &TableInfo,
    pending: BTreeMap<String, u64>,
    policy: &VectorMicrobatchPolicy,
) -> Option<(Option<u64>, u64)> {
    let bytes = pending
        .values()
        .try_fold(0u64, |sum, bytes| sum.checked_add(*bytes))?;
    if policy.min_rows.is_none() {
        return Some((None, bytes));
    }
    if pending.is_empty() {
        return Some((Some(0), 0));
    }
    // A proved byte trigger already suffices; an unavailable row count remains
    // explicitly unknown rather than being invented from the byte count.
    if policy.min_bytes.is_some_and(|threshold| bytes >= threshold) {
        return Some((None, bytes));
    }
    let root = canonical_source_path(&table.table_path).ok()?;
    if !root.starts_with('/') && !root.starts_with("s3://") {
        return None;
    }
    let prefix = format!("{}/", root.trim_end_matches('/'));
    let mut inputs = Vec::with_capacity(pending.len());
    for (path, size) in pending {
        if !path.starts_with(&prefix) || !path.ends_with(".vortex") {
            return None;
        }
        let location = if path.starts_with("s3://") {
            let (_, object) = path.strip_prefix("s3://")?.split_once('/')?;
            Path::from_url_path(object).ok()?
        } else {
            Path::from_url_path(&path).ok()?
        };
        inputs.push((location, size));
    }
    let mut store_options = options.clone();
    if let Some(authority) = root.strip_prefix("s3://") {
        let bucket = authority.split('/').next()?;
        if store_options
            .get("fs.s3a.bucket")
            .is_some_and(|value| value != bucket)
        {
            return None;
        }
        store_options.insert("fs.s3a.bucket".into(), bucket.into());
    }
    let store = store_for_files(&table.table_path, &store_options).ok()?;
    let rows = read_vortex_input_rows(store, &inputs, MAX_METADATA_BYTES).await?;
    Some((Some(rows), bytes))
}

/// Admission preflight only. A failure means immediate normal execution, not a
/// new reader rejection. Bound the declared rotator before the core decoder can
/// allocate, then decline known catalog shapes that require a rebuild.
fn usable_delta_header(
    bytes: &[u8],
    segments: &[lakesoul_metadata::index_catalog::VectorSegmentEntry],
) -> Option<IndexHeader> {
    if bytes.len() > 256 * 1024 || segments.is_empty() || segments.len() > 4096 {
        return None;
    }
    // v2 headers end after the rotator plus CRC; v3 headers append a selector
    // flag and an optional path. Only bound the declared rotator here and let
    // `deserialize` validate the rest, otherwise every v3 header is declined.
    let declared = u64::from_le_bytes(bytes.get(28..36)?.try_into().ok()?);
    if declared.checked_add(40)? > u64::try_from(bytes.len()).ok()? {
        return None;
    }
    let header = IndexHeader::deserialize(bytes).ok()?;
    if header.dim == 0
        || header.dim > 4096
        || header.padded_dim < header.dim
        || header.padded_dim > 16_384
        || !header.padded_dim.is_multiple_of(16)
        || !lakesoul_vector::rabitq::is_supported_total_bits(header.total_bits)
        || header.ex_bits.checked_add(1) != Some(header.total_bits)
    {
        return None;
    }
    use lakesoul_vector::rabitq::rotation::RotatorType;
    let expected = match header.rotator_type {
        RotatorType::MatrixRotator => header
            .padded_dim
            .checked_mul(header.padded_dim)?
            .checked_mul(4)?,
        RotatorType::FhtKacRotator => header.padded_dim.checked_mul(4)?.checked_div(8)?,
    };
    if expected != header.rotator_data.len() {
        return None;
    }
    let mut clusters = BTreeMap::<u32, usize>::new();
    for entry in segments {
        if entry.file_size == 0 || entry.filename.is_empty() {
            return None;
        }
        let anchors = clusters.entry(entry.cluster_id).or_default();
        if entry.segment_version == 0 {
            *anchors += 1;
        }
    }
    if clusters
        .iter()
        .enumerate()
        .any(|(index, (cluster, anchors))| {
            u32::try_from(index).ok() != Some(*cluster) || *anchors != 1
        })
    {
        return None;
    }
    Some(header)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_metadata::index_catalog::VectorSegmentEntry;
    use lakesoul_vector::Metric;
    use lakesoul_vector::rabitq::rotation::RotatorType;

    fn header() -> IndexHeader {
        IndexHeader {
            dim: 8,
            padded_dim: 64,
            metric: Metric::L2,
            rotator_type: RotatorType::FhtKacRotator,
            rotator_data: vec![0; 32],
            ex_bits: 6,
            total_bits: 7,
            key_kind: 1,
            selector_path: None,
        }
    }
    fn anchor() -> VectorSegmentEntry {
        VectorSegmentEntry {
            cluster_id: 0,
            segment_version: 0,
            filename: "base.seg".into(),
            num_vectors: 64,
            file_size: 1024,
            data_files: vec!["base.vortex".into()],
            birth_version: 1,
        }
    }

    #[test]
    fn microbatch_header_bounds_declared_allocations_before_decode() {
        let good = header().serialize();
        assert!(usable_delta_header(&good, &[anchor()]).is_some());
        let mut bomb = good.clone();
        bomb[28..36].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(usable_delta_header(&bomb, &[anchor()]).is_none());
        assert!(usable_delta_header(&good[..35], &[anchor()]).is_none());
        assert!(usable_delta_header(&vec![0; 256 * 1024 + 1], &[anchor()]).is_none());
        let mut bad = header();
        bad.dim = usize::MAX;
        assert!(usable_delta_header(&bad.serialize(), &[anchor()]).is_none());
    }

    #[test]
    fn microbatch_known_rebuild_shapes_are_unknown_not_small_suffixes() {
        let good = header().serialize();
        assert!(usable_delta_header(&good, &[]).is_none());
        let mut missing = anchor();
        missing.segment_version = 1;
        assert!(usable_delta_header(&good, &[missing]).is_none());
        let duplicate = vec![anchor(), anchor()];
        assert!(usable_delta_header(&good, &duplicate).is_none());
        let mut gap = anchor();
        gap.cluster_id = 2;
        assert!(usable_delta_header(&good, &[gap]).is_none());
        let mut wrong_rotator = header();
        wrong_rotator.rotator_data.clear();
        assert!(usable_delta_header(&wrong_rotator.serialize(), &[anchor()]).is_none());
    }
}
