// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Bounded, read-only pending rows for a vector query. No native write, merge,
//! snapshot, cleanup or publication implementation is changed here.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::reader::LakeSoulReader;
use lakesoul_io::session::LakeSoulIOSession;
use lakesoul_io::vector::reader::extract_vector_batch;
use lakesoul_io::vector::search::{VectorHit, VectorShardIdentity};
use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_catalog::IndexReadLeaseGuard;
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path, source_file_bucket,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_vector::IndexKey;
use rootcause::compat::boxed_error::IntoBoxedError;

use crate::vector_query_source::VectorQuerySource;

#[derive(Clone, Copy, Debug)]
pub struct TailBudget {
    pub files: usize,
    pub input_bytes: u64,
    pub rows: usize,
    pub decoded_bytes: usize,
}

impl Default for TailBudget {
    fn default() -> Self {
        fn limit(name: &str, default: usize) -> usize {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .filter(|v: &usize| *v > 0)
                .unwrap_or(default)
        }
        Self {
            files: limit("LAKESOUL_VECTOR_TAIL_MAX_FILES", 8),
            input_bytes: limit("LAKESOUL_VECTOR_TAIL_MAX_BYTES", 16 * 1024 * 1024) as u64,
            rows: limit("LAKESOUL_VECTOR_TAIL_MAX_ROWS", 4096),
            decoded_bytes: limit(
                "LAKESOUL_VECTOR_TAIL_MAX_DECODED_BYTES",
                64 * 1024 * 1024,
            ),
        }
    }
}

/// Returns only an explicitly proven suffix. Basename/inclusion coverage is
/// insufficient: the immutable base and complete UUID arrays must be prefixes.
pub fn pending_files(
    plan: &VectorQuerySource,
    current: &VectorBatchMetadata,
    identity: &VectorShardIdentity,
    planned_files: &[String],
    proof: &IndexSourceSnapshot,
    primary_keys: &[String],
    budget: TailBudget,
) -> Option<Vec<DataFileInfo>> {
    let root = canonical_source_path(&identity.table_root).ok()?;
    let root = root.trim_end_matches('/');
    if (if root.is_empty() { "/" } else { root }) != proof.table_path {
        return None;
    }
    if proof.validate().is_err()
        || !proof.visibility_complete
        || !plan.proof_definition_matches(proof)
        || !plan.current_matches(current)
        || plan.partitions.len() != 1
        || identity.partition_desc != "-5"
        || !plan.table.partitions.split_once(';')?.0.is_empty()
        || proof.partition_desc != identity.partition_desc
        || proof.bucket_id != identity.bucket_id
    {
        return None;
    }
    let canonical = planned_files
        .iter()
        .map(|p| canonical_source_path(p))
        .collect::<lakesoul_metadata::Result<Vec<_>>>()
        .ok()?;
    let target = IndexSourceSnapshot::capture(
        current,
        &canonical,
        IndexSourceCapture {
            partition_desc: identity.partition_desc.clone(),
            column: proof.column.clone(),
            bucket_id: identity.bucket_id,
            index_epoch: proof.index_epoch,
            schema_identity: proof.schema_identity.clone(),
            codebook_id: proof.codebook_id.clone(),
            visibility_complete: false,
        },
    )
    .ok()?;
    if target.table_id != proof.table_id
        || target.source_partition_version < proof.source_partition_version
        || !target
            .metadata_snapshot
            .starts_with(&proof.metadata_snapshot)
        || !target.source_files.starts_with(&proof.source_files)
    {
        return None;
    }
    let mut files = Vec::new();
    for file in &current.data_files {
        if file.partition_desc == identity.partition_desc
            && source_file_bucket(&canonical_source_path(&file.path).ok()?).ok()?
                == identity.bucket_id
        {
            files.push(file.clone());
        }
    }
    if files.len() != canonical.len()
        || files.iter().zip(&canonical).any(|(file, path)| {
            canonical_source_path(&file.path).ok().as_ref() != Some(path)
        })
    {
        return None;
    }
    let suffix = files[proof.source_files.len()..].to_vec();
    if suffix.len() > budget.files {
        return None;
    }
    let mut bytes = 0u64;
    for file in &suffix {
        if file.size <= 0 {
            return None;
        }
        bytes = bytes.checked_add(file.size as u64)?;
        if bytes > budget.input_bytes {
            return None;
        }
        let fields = file.file_exist_cols.split(',').collect::<HashSet<_>>();
        if !fields.contains(proof.column.as_str())
            || !primary_keys.iter().all(|key| fields.contains(key.as_str()))
        {
            return None;
        }
    }
    Some(suffix)
}

/// Immutable rows are cached per exact planned source and pinned base commit.
/// The excluded set includes explicit NULL vectors and rows outside tail top-k.
pub struct PendingTail {
    pub source_version: i32,
    pub target_files: Vec<String>,
    pub excluded: Arc<HashSet<IndexKey>>,
    ids: Vec<IndexKey>,
    vectors: Vec<f32>,
    dim: usize,
    pub input_bytes: u64,
    pub rows: usize,
    pub memory_bytes: usize,
}

impl PendingTail {
    #[allow(clippy::too_many_arguments)]
    pub async fn read(
        files: &[DataFileInfo],
        source_version: i32,
        target_files: Vec<String>,
        column: &str,
        dim: usize,
        full_schema: &SchemaRef,
        primary_keys: &[String],
        object_store_options: &SecretMap,
        table_root: &str,
        context: Arc<TaskContext>,
        guard: &IndexReadLeaseGuard,
        budget: TailBudget,
    ) -> Result<Self> {
        if dim == 0 || dim > 4096 {
            return Err(DataFusionError::Execution(
                "pending vector dimension exceeds bounded tail support".into(),
            ));
        }
        if files.len() > budget.files {
            return Err(DataFusionError::Execution(
                "pending vector file budget exceeded".into(),
            ));
        }
        let input_bytes = files
            .iter()
            .try_fold(0u64, |bytes, file| {
                if file.size <= 0 {
                    None
                } else {
                    bytes.checked_add(file.size as u64)
                }
            })
            .filter(|bytes| *bytes <= budget.input_bytes)
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "pending vector input byte budget exceeded/unknown".into(),
                )
            })?;
        let metadata_bytes = target_files.iter().map(String::len).sum::<usize>();
        if metadata_bytes > budget.decoded_bytes {
            return Err(DataFusionError::Execution(
                "pending vector source descriptor exceeds budget".into(),
            ));
        }
        let mut output = Self {
            source_version,
            target_files,
            excluded: Arc::new(HashSet::new()),
            ids: Vec::new(),
            vectors: Vec::new(),
            dim,
            input_bytes,
            rows: 0,
            memory_bytes: metadata_bytes,
        };
        if files.is_empty() {
            return Ok(output);
        }
        let mut names = primary_keys.to_vec();
        if !names.iter().any(|name| name == column) {
            names.push(column.to_owned());
        }
        let fields = names
            .iter()
            .map(|name| full_schema.field_with_name(name).cloned())
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = Arc::new(arrow::datatypes::Schema::new(fields));
        let codec = KeyCodec::new(
            KeyLayout::from_schema(schema.as_ref(), primary_keys)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?,
        )
        .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
        let batch_size = (budget.decoded_bytes / (dim * 4 + 256))
            .clamp(1, 1024)
            .min(budget.rows.max(1));
        let mut config = LakeSoulIOConfigBuilder::new()
            .with_files(files.iter().map(|f| f.path.clone()).collect::<Vec<_>>())
            .with_schema(schema)
            .with_primary_keys(primary_keys.to_vec())
            .with_prefix(table_root.to_owned())
            .with_batch_size(batch_size);
        for (key, value) in object_store_options {
            config = config.with_object_store_option(key.clone(), value.clone());
        }
        let session =
            LakeSoulIOSession::from_plain_config_and_context(config.build(), context);
        let mut reader = LakeSoulReader::new_with_io_session(session)
            .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
        guard
            .ensure_valid()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        tokio::select! {
            result=reader.start()=>result.map_err(|e|DataFusionError::External(e.into_boxed_error()))?,
            _=guard.cancelled()=>return Err(DataFusionError::Execution("pending vector snapshot lease lost".into())),
        }
        let mut keys = HashSet::new();
        let mut decoded = 0usize;
        loop {
            let next = tokio::select! {batch=reader.next_rb()=>batch,_=guard.cancelled()=>return Err(DataFusionError::Execution("pending vector snapshot lease lost".into()))};
            let Some(batch) = next else {
                break;
            };
            let batch =
                batch.map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            output.rows = output.rows.checked_add(batch.num_rows()).ok_or_else(|| {
                DataFusionError::Execution("pending vector row budget overflow".into())
            })?;
            decoded = decoded
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    DataFusionError::Execution(
                        "pending vector byte budget overflow".into(),
                    )
                })?;
            if output.rows > budget.rows || decoded > budget.decoded_bytes {
                return Err(DataFusionError::Execution(
                    "pending vector decoded tail exceeds budget".into(),
                ));
            }
            for key in codec
                .encode_batch(&batch)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?
            {
                if !keys.insert(key) {
                    return Err(DataFusionError::Execution(
                        "pending vector MOR emitted duplicate primary key".into(),
                    ));
                }
            }
            let vectors = extract_vector_batch(&batch, &codec, column, dim)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            if vectors.vectors.iter().any(|value| !value.is_finite()) {
                return Err(DataFusionError::Execution(
                    "pending vector contains non-finite component".into(),
                ));
            }
            output.ids.extend(vectors.ids);
            output.vectors.extend(vectors.vectors);
        }
        guard
            .ensure_valid()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        output.memory_bytes = output.vectors.capacity() * std::mem::size_of::<f32>()
            + keys
                .iter()
                .map(|key| key.as_bytes().len() + 64)
                .sum::<usize>()
            + output
                .ids
                .iter()
                .map(|key| key.as_bytes().len() + 32)
                .sum::<usize>()
            + output.target_files.iter().map(String::len).sum::<usize>();
        if output.memory_bytes > budget.decoded_bytes {
            return Err(DataFusionError::Execution(
                "pending vector cache entry exceeds budget".into(),
            ));
        }
        output.excluded = Arc::new(keys);
        Ok(output)
    }

    pub fn scores(
        &self,
        query: &[f32],
        metric: &str,
        top_k: usize,
    ) -> Result<Vec<VectorHit>> {
        if query.len() != self.dim || query.iter().any(|value| !value.is_finite()) {
            return Err(DataFusionError::Execution(
                "pending vector query dimension/value mismatch".into(),
            ));
        }
        let ip = metric.eq_ignore_ascii_case("IP");
        if !ip && !metric.eq_ignore_ascii_case("L2") {
            return Err(DataFusionError::Execution(
                "pending vector metric unsupported".into(),
            ));
        }
        let mut hits = self
            .ids
            .iter()
            .zip(self.vectors.chunks_exact(self.dim))
            .map(|(key, vector)| {
                let score = if ip {
                    // Match the index hit convention (`dot - 1`, larger is
                    // closer) so the pending rows and the index candidates can
                    // be ranked in one map.
                    lakesoul_vector::rabitq::ip_index_score(
                        vector.iter().zip(query).map(|(x, y)| x * y).sum(),
                    )
                } else {
                    vector
                        .iter()
                        .zip(query)
                        .map(|(x, y)| {
                            let delta = x - y;
                            delta * delta
                        })
                        .sum()
                };
                VectorHit {
                    key: key.clone(),
                    score,
                    version: 0,
                    birth_version: 0,
                }
            })
            .collect::<Vec<_>>();
        if hits.iter().any(|hit| !hit.score.is_finite()) {
            return Err(DataFusionError::Execution(
                "pending vector score is not finite".into(),
            ));
        }
        hits.sort_by(|a, b| {
            let order = a.score.total_cmp(&b.score);
            (if ip { order.reverse() } else { order }).then_with(|| a.key.cmp(&b.key))
        });
        hits.truncate(top_k);
        Ok(hits)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_metadata_proto::entity::{PartitionInfo, TableInfo, Uuid};
    fn fixture() -> (
        VectorQuerySource,
        VectorBatchMetadata,
        VectorShardIdentity,
        Vec<String>,
        IndexSourceSnapshot,
    ) {
        let info = TableInfo {
            table_id: "tail-table".into(),
            table_path: "file:///data/tail".into(),
            table_schema: "[]".into(),
            properties: "{}".into(),
            partitions: ";id".into(),
            ..Default::default()
        };
        let file = |name: &str| DataFileInfo {
            partition_desc: "-5".into(),
            path: format!("file:///data/tail/part-{name}_0.vortex"),
            size: 10,
            file_exist_cols: "id,vec".into(),
            ..Default::default()
        };
        let mut meta = VectorBatchMetadata {
            table_info: info,
            partitions: vec![PartitionInfo {
                table_id: "tail-table".into(),
                partition_desc: "-5".into(),
                version: 0,
                snapshot: vec![Uuid { high: 0, low: 1 }],
                ..Default::default()
            }],
            data_files: vec![file("base")],
            index_views: std::collections::HashMap::new(),
        };
        let proof = IndexSourceSnapshot::capture(
            &meta,
            &[canonical_source_path(&meta.data_files[0].path).unwrap()],
            IndexSourceCapture {
                partition_desc: "-5".into(),
                column: "vec".into(),
                bucket_id: 0,
                index_epoch: 0,
                schema_identity: "schema".into(),
                codebook_id: "book".into(),
                visibility_complete: true,
            },
        )
        .unwrap();
        meta.partitions[0].version = 1;
        meta.partitions[0].snapshot.push(Uuid { high: 0, low: 2 });
        meta.data_files.push(file("pending"));
        let plan = VectorQuerySource::new(
            Arc::new(meta.table_info.clone()),
            meta.partitions.clone(),
        );
        let identity = VectorShardIdentity {
            table_root: meta.table_info.table_path.clone(),
            partition_desc: "-5".into(),
            bucket_id: 0,
        };
        let files = meta
            .data_files
            .iter()
            .map(|file| file.path.clone())
            .collect();
        (plan, meta, identity, files, proof)
    }
    #[test]
    fn tail_prefix_and_physical_columns_are_required() {
        let (plan, mut meta, identity, files, proof) = fixture();
        let keys = vec!["id".into()];
        assert_eq!(
            pending_files(
                &plan,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .unwrap()
            .len(),
            1
        );
        meta.data_files[1].file_exist_cols = "id,payload".into();
        assert!(
            pending_files(
                &plan,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .is_none()
        );
        meta.data_files[1].file_exist_cols = "".into();
        assert!(
            pending_files(
                &plan,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .is_none()
        );
        meta.data_files[1].file_exist_cols = "id,vec".into();
        meta.partitions[0].snapshot.reverse();
        let same_version_different_snapshot = VectorQuerySource::new(
            Arc::new(meta.table_info.clone()),
            meta.partitions.clone(),
        );
        assert!(
            pending_files(
                &same_version_different_snapshot,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .is_none()
        );
    }
    #[test]
    fn tail_rejects_reordered_paths_authority_and_input_budget() {
        let (plan, mut meta, mut identity, mut files, proof) = fixture();
        let keys = vec!["id".into()];
        let budget = TailBudget {
            files: 0,
            ..TailBudget::default()
        };
        assert!(
            pending_files(&plan, &meta, &identity, &files, &proof, &keys, budget)
                .is_none()
        );
        let budget = TailBudget {
            input_bytes: 1,
            ..TailBudget::default()
        };
        assert!(
            pending_files(&plan, &meta, &identity, &files, &proof, &keys, budget)
                .is_none()
        );
        identity.table_root = "s3://other/data/tail".into();
        assert!(
            pending_files(
                &plan,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .is_none()
        );
        identity.table_root = meta.table_info.table_path.clone();
        meta.data_files.reverse();
        files.reverse();
        assert!(
            pending_files(
                &plan,
                &meta,
                &identity,
                &files,
                &proof,
                &keys,
                TailBudget::default()
            )
            .is_none()
        );
    }
    #[test]
    fn tail_scores_match_index_conventions_and_keep_all_shadow_keys() {
        let a = IndexKey::new([1]);
        let b = IndexKey::new([2]);
        let null = IndexKey::new([3]);
        let tail = PendingTail {
            source_version: 1,
            target_files: vec![],
            excluded: Arc::new(
                [a.clone(), b.clone(), null.clone()].into_iter().collect(),
            ),
            ids: vec![a.clone(), b.clone()],
            vectors: vec![1.0, 0.0, 0.0, 3.0],
            dim: 2,
            input_bytes: 0,
            rows: 3,
            memory_bytes: 0,
        };
        let l2 = tail.scores(&[1.0, 1.0], "L2", 1).unwrap();
        assert_eq!(l2[0].key, a);
        assert_eq!(l2[0].score, 1.0);
        // The IP index reports `dot - 1` as its raw score, so the exact tail
        // must use the same convention: merging a raw `dot` here would rank
        // every pending row above every indexed row.
        let ip = tail.scores(&[1.0, 1.0], "IP", 1).unwrap();
        assert_eq!(ip[0].key, b);
        assert_eq!(
            ip[0].score,
            3.0 - lakesoul_vector::rabitq::IP_INDEX_SCORE_OFFSET
        );
        assert_eq!(tail.excluded.len(), 3);
        assert!(tail.excluded.contains(&null));
    }
}
