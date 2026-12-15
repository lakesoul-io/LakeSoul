// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! A bounded scheduling estimate, not a replacement for source validation at
//! publication or query time. This module never changes native or queue state.

use std::collections::HashSet;

use serde::Deserialize;
use tokio_postgres::IsolationLevel;

use super::{
    MetaDataClient, QueryType, Result, VECTOR_MICROBATCH_DEFINITION_BYTES,
    VectorMicrobatchCandidate, microbatch_current, microbatch_json_fits, microbatch_text,
};
use crate::index_source::{
    INDEX_SOURCE_PROTOCOL_VERSION, VectorMetadataRelation, canonical_source_path,
    require_vector_metadata_writer, source_file_bucket,
};

const MAX_HEADS: usize = 16;
const MAX_TAIL_FILES: usize = 32;
const MAX_TAIL_BYTES: usize = 128 * 1024;
const APPEND_SUFFIX_SQL: &str = include_str!("vector_microbatch_suffix.sql");

/// Only the append suffix is transferred to the estimator. Size is the native
/// descriptor's physical stored-byte count, never a decoded-memory bound.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorMicrobatchFile {
    pub path: String,
    pub size: i64,
    pub file_exist_cols: String,
}

impl MetaDataClient {
    /// Prove a narrow append suffix against all supplied exact current heads.
    ///
    /// The caller supplies the complete, already shape-checked head set for a
    /// single indexed column (at most sixteen buckets). Unknown or malformed
    /// evidence returns None; errors, including the server's statement timeout,
    /// are unknown estimates too. Normal catchup must keep its own source guards.
    pub async fn vector_microbatch_suffix(
        &self,
        candidate: &VectorMicrobatchCandidate,
        head_cids: &[i64],
    ) -> Result<Option<Vec<VectorMicrobatchFile>>> {
        let Some((version, epoch, root)) = suffix_inputs(candidate, head_cids)? else {
            return Ok(None);
        };
        let ids = head_cids.to_vec();
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        tx.batch_execute("set local statement_timeout = '300ms'")
            .await?;
        require_vector_metadata_writer(&tx, VectorMetadataRelation::Source).await?;
        let status = &candidate.status;
        let (current_version, current_epoch, definition) =
            microbatch_current(&tx, &status.table_id, &status.partition_desc).await?;
        if current_version != Some(version)
            || current_epoch != Some(epoch)
            || definition != candidate.definition
        {
            return Ok(None);
        }
        let row = tx
            .query_opt(
                APPEND_SUFFIX_SQL,
                &[
                    &status.table_id,
                    &status.partition_desc,
                    &version,
                    &epoch,
                    &ids,
                    &root,
                    &INDEX_SOURCE_PROTOCOL_VERSION,
                ],
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let payload: serde_json::Value = row.try_get("files")?;
        if !microbatch_json_fits(&payload, MAX_TAIL_BYTES) {
            return Ok(None);
        }
        let Ok(files) = serde_json::from_value::<Vec<VectorMicrobatchFile>>(payload)
        else {
            return Ok(None);
        };
        if !valid_suffix_files(&root, &files) {
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(files))
    }
}

fn suffix_inputs(
    candidate: &VectorMicrobatchCandidate,
    head_cids: &[i64],
) -> Result<Option<(i32, i64, String)>> {
    if head_cids.is_empty()
        || head_cids.len() > MAX_HEADS
        || head_cids.iter().any(|cid| *cid <= 0)
        || head_cids.iter().collect::<HashSet<_>>().len() != head_cids.len()
    {
        return Ok(None);
    }
    let status = &candidate.status;
    microbatch_text(&status.table_id, 4096, "table_id")?;
    microbatch_text(&status.partition_desc, 16384, "partition_desc")?;
    let (Some(version), Some(epoch)) = (
        candidate.current_source_version,
        candidate.current_index_epoch,
    ) else {
        return Ok(None);
    };
    if version < 0
        || epoch < 0
        || status.desired_source_version != version
        || status.desired_index_epoch != epoch
        || !candidate.definition.is_object()
        || !microbatch_json_fits(
            &candidate.definition,
            VECTOR_MICROBATCH_DEFINITION_BYTES,
        )
        || candidate
            .definition
            .get("table_id")
            .and_then(|v| v.as_str())
            != Some(status.table_id.as_str())
    {
        return Ok(None);
    }
    let Some(path) = candidate
        .definition
        .get("table_path")
        .and_then(|v| v.as_str())
    else {
        return Ok(None);
    };
    let Ok(root) = canonical_source_path(path) else {
        return Ok(None);
    };
    let root = root.trim_end_matches('/');
    // Percent escapes have no agreed URI-to-local-object mapping here. The
    // first experiment handles canonical absolute local paths only.
    if !root.starts_with('/')
        || root.starts_with("//")
        || root.is_empty()
        || root.len() > 4096
        || root.contains('%')
        || root.chars().any(char::is_control)
    {
        return Ok(None);
    }
    Ok(Some((version, epoch, root.to_owned())))
}

fn valid_suffix_files(root: &str, files: &[VectorMicrobatchFile]) -> bool {
    if files.len() > MAX_TAIL_FILES {
        return false;
    }
    let prefix = format!("{root}/");
    let mut seen = HashSet::with_capacity(files.len());
    files.iter().all(|file| {
        file.path.len() <= 4096
            && file.file_exist_cols.len() <= 16384
            && !file.path.chars().any(char::is_control)
            && !file.file_exist_cols.contains('\0')
            && !file.path.contains('%')
            && file.path.starts_with(&prefix)
            && !file.path.ends_with('/')
            && file.size > 0
            && canonical_source_path(&file.path).is_ok_and(|p| p == file.path)
            && source_file_bucket(&file.path).is_ok_and(|bucket| bucket < 16)
            && seen.insert(file.path.as_str())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_metadata_proto::entity::FileOp;

    #[test]
    fn native_operation_names_are_exact_lowercase() {
        assert_eq!(FileOp::Add.as_str_name(), "add");
        assert_eq!(FileOp::Del.as_str_name(), "del");
        assert!(FileOp::from_str_name("ADD").is_none());
    }

    #[test]
    fn returned_files_are_narrow_local_and_canonical() {
        let good = VectorMicrobatchFile {
            path: "/tmp/table/part-new_3.vortex".into(),
            size: 10,
            file_exist_cols: "id,vec".into(),
        };
        assert!(valid_suffix_files(
            "/tmp/table",
            std::slice::from_ref(&good)
        ));
        for path in [
            "/tmp/table2/part-new_3.vortex",
            "file:///tmp/table/part-new_3.vortex",
            "/tmp/table/../part-new_3.vortex",
            "/tmp/table/part-new_16.vortex",
            "s3://bucket/table/part-new_3.vortex",
        ] {
            assert!(!valid_suffix_files(
                "/tmp/table",
                &[VectorMicrobatchFile {
                    path: path.into(),
                    ..good.clone()
                }],
            ));
        }
        assert!(!valid_suffix_files("/tmp/table", &[good.clone(), good]));
    }
}
