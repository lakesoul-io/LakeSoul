// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Source identity carried by vector plans only. Native scans and publication
//! are unchanged; an incomplete or changed binding merely disables acceleration.

use std::sync::Arc;

use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_source::{IndexSourceSnapshot, canonical_source_path};
use lakesoul_metadata_proto::entity::{PartitionInfo, TableInfo};

#[derive(Clone)]
pub struct VectorSourceClient(pub lakesoul_metadata::MetaDataClientRef);

impl std::fmt::Debug for VectorSourceClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VectorSourceClient")
    }
}

#[derive(Clone, Debug)]
pub struct VectorQuerySource {
    pub table: Arc<TableInfo>,
    pub partitions: Vec<PartitionInfo>,
}

pub fn snapshot_ids(partition: &PartitionInfo) -> Vec<String> {
    partition
        .snapshot
        .iter()
        .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
        .collect()
}

fn canonical_root(path: &str) -> Option<String> {
    let path = canonical_source_path(path).ok()?;
    let trimmed = path.trim_end_matches('/');
    Some(if trimmed.is_empty() {
        "/".into()
    } else {
        trimmed.into()
    })
}

impl VectorQuerySource {
    pub fn new(table: Arc<TableInfo>, partitions: Vec<PartitionInfo>) -> Self {
        Self { table, partitions }
    }

    pub fn partition(&self, desc: &str) -> Option<&PartitionInfo> {
        self.partitions
            .iter()
            .find(|part| part.partition_desc == desc)
    }

    pub fn proof_definition_matches(&self, proof: &IndexSourceSnapshot) -> bool {
        self.table.table_id == proof.table_id
            && canonical_root(&self.table.table_path).as_deref()
                == Some(proof.table_path.as_str())
            && self.table.table_schema == proof.schema.table_schema
            && self.table.partitions == proof.schema.partition_spec
            && self.table.table_schema_arrow_ipc == proof.schema.arrow_ipc
            && self.table.table_schema_arrow_ipc_json_hash
                == proof.schema.arrow_ipc_json_hash
            && serde_json::from_str::<serde_json::Value>(&self.table.properties)
                .ok()
                .map(|properties| {
                    lakesoul_metadata::index_source::stable_table_properties(&properties)
                })
                .as_ref()
                == Some(&lakesoul_metadata::index_source::stable_table_properties(
                    &proof.table_properties,
                ))
    }

    pub fn exact_proof_matches(&self, proof: &IndexSourceSnapshot) -> bool {
        self.proof_definition_matches(proof)
            && self.partition(&proof.partition_desc).is_some_and(|part| {
                part.table_id == proof.table_id
                    && part.version == proof.source_partition_version
                    && snapshot_ids(part) == proof.metadata_snapshot
            })
    }

    /// A native snapshot read back after taking the existing snapshot read lease
    /// must still be the plan's complete selected source, including UUID order.
    pub fn current_matches(&self, current: &VectorBatchMetadata) -> bool {
        let table = &current.table_info;
        let (Some(root), Some(actual_root)) = (
            canonical_root(&self.table.table_path),
            canonical_root(&table.table_path),
        ) else {
            return false;
        };
        let (Ok(properties), Ok(actual_properties)) = (
            serde_json::from_str::<serde_json::Value>(&self.table.properties),
            serde_json::from_str::<serde_json::Value>(&table.properties),
        ) else {
            return false;
        };
        !self.partitions.is_empty()
            && self.table.table_id == table.table_id
            && root == actual_root
            && self.table.table_schema == table.table_schema
            && self.table.table_schema_arrow_ipc == table.table_schema_arrow_ipc
            && self.table.table_schema_arrow_ipc_json_hash
                == table.table_schema_arrow_ipc_json_hash
            && self.table.partitions == table.partitions
            && properties == actual_properties
            && self.partitions.iter().all(|part| {
                part.table_id == self.table.table_id
                    && current.partitions.iter().any(|actual| {
                        actual.table_id == part.table_id
                            && actual.partition_desc == part.partition_desc
                            && actual.version == part.version
                            && actual.snapshot == part.snapshot
                    })
            })
    }

    /// Logical UUID identity is required in addition to version: versions can be
    /// reused after a partition is removed and recreated with different files.
    pub fn listing_key(table: &TableInfo, part: &PartitionInfo) -> String {
        let mut key = format!(
            "{}\0{}\0{}\0{}",
            table.table_id, table.table_path, part.partition_desc, part.version
        );
        for id in &part.snapshot {
            key.push_str(&format!("\0{:016x}{:016x}", id.high, id.low));
        }
        key
    }

    pub fn cache_key(&self) -> String {
        // Bind the complete planned definition, not just version/UUIDs. This lets
        // a cache hit reuse its immutable, already-validated source evidence
        // while still fencing schema/property/partition changes between plans.
        let mut key = serde_json::to_string(&(
            &self.table.table_id,
            &self.table.table_path,
            &self.table.table_schema,
            &self.table.table_schema_arrow_ipc,
            &self.table.table_schema_arrow_ipc_json_hash,
            &self.table.properties,
            &self.table.partitions,
            &self.table.domain,
        ))
        .expect("source definition contains only serializable fields");
        key.push('\u{0}');
        for part in &self.partitions {
            key.push_str(&Self::listing_key(&self.table, part));
            key.push('\u{1}');
        }
        key
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_metadata::index_source::{
        INDEX_SOURCE_PROTOCOL_VERSION, IndexSourceSchema,
    };
    use lakesoul_metadata_proto::entity::Uuid;

    fn fixture() -> (VectorQuerySource, IndexSourceSnapshot) {
        let table = Arc::new(TableInfo {
            table_id: "table-a".into(),
            table_path: "file:///data".into(),
            table_schema: "[]".into(),
            partitions: ";id".into(),
            properties: "{}".into(),
            ..Default::default()
        });
        let part = PartitionInfo {
            table_id: table.table_id.clone(),
            partition_desc: "-5".into(),
            version: 2,
            snapshot: vec![Uuid { high: 1, low: 2 }],
            ..Default::default()
        };
        let proof = IndexSourceSnapshot {
            protocol_version: INDEX_SOURCE_PROTOCOL_VERSION,
            table_id: table.table_id.clone(),
            table_path: "/data".into(),
            partition_desc: part.partition_desc.clone(),
            column: "vec".into(),
            bucket_id: 0,
            source_partition_version: part.version,
            index_epoch: 0,
            schema_identity: "schema".into(),
            codebook_id: "book".into(),
            visibility_complete: true,
            cdc_visibility_complete: false,
            schema: IndexSourceSchema {
                table_schema: table.table_schema.clone(),
                partition_spec: table.partitions.clone(),
                arrow_ipc: vec![],
                arrow_ipc_json_hash: String::new(),
            },
            table_properties: serde_json::json!({}),
            metadata_snapshot: snapshot_ids(&part),
            source_files: vec![],
        };
        (VectorQuerySource::new(table, vec![part]), proof)
    }

    #[test]
    fn vector_plan_rejects_recreated_table_and_same_version_snapshot() {
        let (mut plan, proof) = fixture();
        assert!(plan.exact_proof_matches(&proof));
        let original_key = plan.cache_key();
        plan.partitions[0].snapshot[0].low += 1;
        assert!(!plan.exact_proof_matches(&proof));
        assert_ne!(plan.cache_key(), original_key);
        let (mut plan, proof) = fixture();
        Arc::make_mut(&mut plan.table).table_id = "recreated".into();
        assert!(!plan.exact_proof_matches(&proof));
    }

    #[test]
    fn coherent_source_recheck_rejects_uuid_change_and_unknown_definition() {
        let (mut plan, _) = fixture();
        let mut current = VectorBatchMetadata {
            table_info: (*plan.table).clone(),
            partitions: plan.partitions.clone(),
            data_files: vec![],
            index_views: std::collections::HashMap::new(),
        };
        assert!(plan.current_matches(&current));
        current.partitions[0].snapshot[0].low += 1;
        assert!(!plan.current_matches(&current));
        current.partitions = plan.partitions.clone();
        Arc::make_mut(&mut plan.table).properties = "invalid json".into();
        current.table_info.properties = "invalid json".into();
        assert!(!plan.current_matches(&current));
    }

    #[test]
    fn cache_identity_includes_every_immutable_definition_component() {
        let (plan, _) = fixture();
        let key = plan.cache_key();
        let edits: [fn(&mut TableInfo); 8] = [
            |t| t.table_id.push('x'),
            |t| t.table_path.push('x'),
            |t| t.table_schema.push('x'),
            |t| t.table_schema_arrow_ipc.push(1),
            |t| t.table_schema_arrow_ipc_json_hash.push('x'),
            |t| t.properties = "{\"vector_maintenance_mode\":\"balanced\"}".into(),
            |t| t.partitions.push('x'),
            |t| t.domain.push('x'),
        ];
        for edit in edits {
            let mut changed = plan.clone();
            edit(Arc::make_mut(&mut changed.table));
            assert_ne!(key, changed.cache_key());
        }
    }

    #[test]
    fn vector_plan_binds_partition_spec_schema_and_properties() {
        let (mut plan, proof) = fixture();
        Arc::make_mut(&mut plan.table).partitions = "range;id".into();
        assert!(!plan.exact_proof_matches(&proof));
        let (mut plan, proof) = fixture();
        Arc::make_mut(&mut plan.table).table_schema = "changed".into();
        assert!(!plan.exact_proof_matches(&proof));
        // Vector-owned derived properties move with availability/epoch
        // publication and are not part of the captured source definition, so
        // they must not invalidate an otherwise exact proof.
        let (mut plan, proof) = fixture();
        Arc::make_mut(&mut plan.table).properties =
            "{\"vector_index_epoch\":1,\"vector_index_available\":true}".into();
        assert!(plan.exact_proof_matches(&proof));
        // A stable (non-derived) property change still binds the definition.
        let (mut plan, proof) = fixture();
        Arc::make_mut(&mut plan.table).properties =
            "{\"vector_maintenance\":{\"mode\":\"legacy\"}}".into();
        assert!(!plan.exact_proof_matches(&proof));
    }
}
