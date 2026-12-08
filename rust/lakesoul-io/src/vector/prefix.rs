// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Object-store prefixes for logical index shards.
//!
//! The canonical identity is the trusted table root, logical partition
//! descriptor and hash bucket, independent of physical compaction directories.
//! File-only interfaces remain available for callers without that metadata.

use std::collections::HashSet;

use lakesoul_common::IndexKind;
use rootcause::report;

/// Render one logical index shard using catalog metadata, without inspecting
/// data-file locations.
///
/// `logical_partition_desc` uses LakeSoul's metadata encoding: comma-separated
/// `key=value` entries, or `-5` (also accepted as empty) for an unpartitioned
/// table. Commas are reserved separators in that encoding; already escaped
/// values are kept unchanged. Invalid entries are rejected instead of treating
/// a comma inside a value as a path separator. Partition values are never
/// interpreted as maintenance directory names.
///
/// Local roots retain their leading slash. For `s3://` and `s3a://` roots the
/// bucket is omitted because the ObjectStore already identifies it. `column`
/// must be a single path component; this function does not invent a different
/// escaping convention for existing index paths.
pub fn canonical_index_prefix(
    table_root: &str,
    logical_partition_desc: &str,
    bucket_id: u32,
    kind: IndexKind,
    column: &str,
) -> crate::Result<String> {
    let root = StorePath::parse(table_root)
        .ok_or_else(|| report!("invalid index table root: '{}'", table_root))?;
    if !valid_component(column) {
        return Err(report!("invalid index column path component: '{}'", column));
    }
    let partition_path =
        if logical_partition_desc.is_empty() || logical_partition_desc == "-5" {
            "-5".to_string()
        } else {
            let mut entries = Vec::new();
            for entry in logical_partition_desc.split(',') {
                let Some((key, _value)) = entry.split_once('=') else {
                    return Err(report!(
                        "invalid logical partition descriptor: '{}'",
                        logical_partition_desc
                    ));
                };
                if !valid_component(key) || !valid_relative_path(entry) {
                    return Err(report!(
                        "invalid logical partition descriptor: '{}'",
                        logical_partition_desc
                    ));
                }
                entries.push(entry);
            }
            entries.join("/")
        };
    Ok(render_prefix(
        root.path,
        &partition_path,
        bucket_id,
        kind,
        column,
    ))
}

/// Derive index shard prefixes from files beneath a trusted table prefix.
///
/// This compatibility interface can only infer logical partitions from the
/// relative file parent. It removes exact leading `compactdir<digits>` and
/// `compact_<digits>` maintenance directories immediately below the root, and
/// leaves all other components unchanged. Files outside the root or in another
/// S3 bucket are ignored. Prefer [`canonical_index_prefix`] when catalog shard
/// identity is available.
pub fn derive_index_prefixes(
    file_paths: &[String],
    table_prefix: &str,
    kind: IndexKind,
    column: &str,
) -> Vec<(String, u32)> {
    if !valid_component(column) {
        return Vec::new();
    }
    let Some(mut root) = StorePath::parse(table_prefix) else {
        return Vec::new();
    };
    // Older callers pass a scheme-less S3 prefix, sometimes including the
    // bucket. Anchor it to the first file's bucket without confusing a local
    // absolute path with an object-store prefix.
    if root.bucket.is_none()
        && !table_prefix.starts_with('/')
        && !table_prefix.starts_with("file://")
        && let Some(bucket) = file_paths
            .first()
            .and_then(|file| StorePath::parse(file))
            .and_then(|file| file.bucket)
    {
        root.bucket = Some(bucket);
        if let Some(path) = root
            .path
            .strip_prefix(bucket)
            .and_then(|p| p.strip_prefix('/'))
        {
            root.path = path;
        } else if root.path == bucket {
            root.path = "";
        }
    }
    let mut seen: HashSet<(String, u32)> = HashSet::new();
    let mut result = Vec::new();
    for file_path in file_paths {
        let Some(bucket_id) = crate::helpers::extract_hash_bucket_id(file_path) else {
            continue;
        };
        let Some(file) = StorePath::parse(file_path) else {
            continue;
        };
        if file.bucket.is_some() && file.bucket != root.bucket {
            continue;
        }
        if root.bucket.is_some() && file_path.starts_with("file://") {
            continue;
        }
        let Some(relative) = relative_to_root(file.path, root.path) else {
            continue;
        };
        if !valid_relative_path(relative) {
            continue;
        }
        let parent = relative
            .rsplit_once('/')
            .map(|(parent, _)| parent)
            .unwrap_or("");
        let mut partition = parent;
        while let Some((first, rest)) = partition.split_once('/') {
            if !is_maintenance_directory(first) {
                break;
            }
            partition = rest;
        }
        if is_maintenance_directory(partition) {
            partition = "";
        }
        let partition = if partition.is_empty() {
            "-5"
        } else {
            partition
        };
        if seen.insert((partition.to_string(), bucket_id)) {
            result.push((
                render_prefix(root.path, partition, bucket_id, kind, column),
                bucket_id,
            ));
        }
    }
    result
}

/// Render the file-derived ("legacy") layout of a logical index shard.
///
/// Builders that only know a shard's files derive their prefix from the first
/// file's parent ([`shard_index_prefix`]). For a partitioned table that parent
/// already contains the partition directory, so the index lands inside it as
/// `<table_root>/<partition_path>/_vector_index/<column>/-5/<bucket>`. The
/// catalog's canonical layout instead puts the partition under the index
/// directory (`canonical_index_prefix`). Both layouts exist in the wild (the
/// Python maintenance path and the inline Rust auto-build use the file-derived
/// one; the maintenance worker and SQL writes use the canonical one), so the
/// reader has to be able to resolve either.
///
/// `logical_partition_desc` uses the same metadata encoding as
/// [`canonical_index_prefix`]; its entries become nested directories. `-5`
/// (or empty) yields the unpartitioned layout, which already equals the
/// canonical one.
pub fn legacy_partition_index_prefix(
    table_root: &str,
    logical_partition_desc: &str,
    bucket_id: u32,
    kind: IndexKind,
    column: &str,
) -> crate::Result<String> {
    if !valid_component(column) {
        return Err(report!("invalid index column path component: '{}'", column));
    }
    if logical_partition_desc.is_empty() || logical_partition_desc == "-5" {
        // Unpartitioned shards already use the canonical layout.
        return canonical_index_prefix(table_root, "-5", bucket_id, kind, column);
    }
    let root = StorePath::parse(table_root)
        .ok_or_else(|| report!("invalid index table root: '{}'", table_root))?;
    let partition_path =
        if logical_partition_desc.is_empty() || logical_partition_desc == "-5" {
            "-5".to_string()
        } else {
            let mut entries = Vec::new();
            for entry in logical_partition_desc.split(',') {
                let Some((key, _value)) = entry.split_once('=') else {
                    return Err(report!(
                        "invalid logical partition descriptor: '{}'",
                        logical_partition_desc
                    ));
                };
                if !valid_component(key) || !valid_relative_path(entry) {
                    return Err(report!(
                        "invalid logical partition descriptor: '{}'",
                        logical_partition_desc
                    ));
                }
                entries.push(entry);
            }
            entries.join("/")
        };
    let path = root.path.trim_end_matches('/');
    let separator = if path.is_empty() { "" } else { "/" };
    Ok(format!(
        "{path}{separator}{partition_path}/{}/{column}/-5/{bucket_id}",
        kind.directory()
    ))
}

/// Derive a prefix using the first file's parent as the table prefix.
///
/// Kept for callers that have no table metadata. The parent may itself contain
/// a logical partition or a physical compaction directory; it cannot establish
/// a canonical table root. New builders should use [`canonical_index_prefix`].
pub fn shard_index_prefix(
    file_paths: &[String],
    kind: IndexKind,
    column: &str,
) -> String {
    let prefix = crate::index::reader::table_prefix(file_paths);
    derive_index_prefixes(file_paths, &prefix, kind, column)
        .first()
        .map(|(prefix, _)| prefix.clone())
        .unwrap_or_else(|| format!("{}/{column}/-5/0/", kind.directory()))
}

#[derive(Clone, Copy)]
struct StorePath<'a> {
    bucket: Option<&'a str>,
    path: &'a str,
}

impl<'a> StorePath<'a> {
    fn parse(path: &'a str) -> Option<Self> {
        if let Some(rest) = path
            .strip_prefix("s3://")
            .or_else(|| path.strip_prefix("s3a://"))
        {
            let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                return None;
            }
            Some(Self {
                bucket: Some(bucket),
                path,
            })
        } else {
            let path = path.strip_prefix("file://").unwrap_or(path);
            if path.contains("://") {
                return None;
            }
            Some(Self { bucket: None, path })
        }
    }
}

fn relative_to_root<'a>(path: &'a str, root: &str) -> Option<&'a str> {
    if root.is_empty() {
        return Some(path);
    }
    let root = root.trim_end_matches('/');
    // Trimming a filesystem root must retain the absolute-path boundary.
    if root.is_empty() {
        return path.strip_prefix('/');
    }
    path.strip_prefix(root)?.strip_prefix('/')
}

fn valid_component(component: &str) -> bool {
    !component.is_empty()
        && component != "."
        && component != ".."
        && !component.contains(['/', '\\', '\0'])
}

fn valid_relative_path(path: &str) -> bool {
    path.split('/').all(valid_component)
}

fn is_maintenance_directory(component: &str) -> bool {
    component
        .strip_prefix("compactdir")
        .or_else(|| component.strip_prefix("compact_"))
        .is_some_and(|suffix| {
            !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
        })
}

fn render_prefix(
    table_path: &str,
    partition_path: &str,
    bucket_id: u32,
    kind: IndexKind,
    column: &str,
) -> String {
    let path = table_path.trim_end_matches('/');
    let separator = if table_path.is_empty() { "" } else { "/" };
    format!(
        "{path}{separator}{}/{column}/{partition_path}/{bucket_id}",
        kind.directory()
    )
}

/// Strip one recognised URL scheme. S3 bucket handling belongs to the caller.
pub fn strip_scheme(path: &str) -> &str {
    path.strip_prefix("file://")
        .or_else(|| path.strip_prefix("s3://"))
        .or_else(|| path.strip_prefix("s3a://"))
        .unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::legacy_partition_index_prefix;
    use lakesoul_common::IndexKind;

    #[test]
    fn legacy_layout_matches_the_file_derived_partition_prefix() {
        // File-derived builders put a partitioned index inside the partition
        // directory with the synthetic "-5" partition segment.
        assert_eq!(
            legacy_partition_index_prefix(
                "file:///tmp/tbl",
                "grp=a",
                2,
                IndexKind::Vector,
                "vec"
            )
            .unwrap(),
            "/tmp/tbl/grp=a/_vector_index/vec/-5/2"
        );
        // Multi-key partitions become nested directories, metadata order kept.
        assert_eq!(
            legacy_partition_index_prefix(
                "/tmp/tbl",
                "a=1,b=2",
                0,
                IndexKind::Vector,
                "vec"
            )
            .unwrap(),
            "/tmp/tbl/a=1/b=2/_vector_index/vec/-5/0"
        );
        // Unpartitioned tables already share the canonical layout.
        assert_eq!(
            legacy_partition_index_prefix("/tmp/tbl", "-5", 1, IndexKind::Vector, "vec")
                .unwrap(),
            "/tmp/tbl/_vector_index/vec/-5/1"
        );
        assert!(
            legacy_partition_index_prefix("/tmp/tbl", "bad", 0, IndexKind::Vector, "vec")
                .is_err()
        );
    }

    use super::*;

    #[test]
    fn canonical_prefix_uses_metadata_and_preserves_partition_values() {
        for root in ["/tmp/table", "file:///tmp/table/"] {
            assert_eq!(
                canonical_index_prefix(
                    root,
                    "p=compactdir1,q=compact_123",
                    7,
                    IndexKind::Vector,
                    "vec"
                )
                .unwrap(),
                "/tmp/table/_vector_index/vec/p=compactdir1/q=compact_123/7"
            );
        }
        assert_eq!(
            canonical_index_prefix(
                "/tmp/table",
                "p=a%2Cb,q=x=y",
                2,
                IndexKind::Text,
                "body"
            )
            .unwrap(),
            "/tmp/table/_text_index/body/p=a%2Cb/q=x=y/2"
        );
        for partition in ["", "-5"] {
            assert_eq!(
                canonical_index_prefix(
                    "/tmp/table",
                    partition,
                    0,
                    IndexKind::Vector,
                    "vec"
                )
                .unwrap(),
                "/tmp/table/_vector_index/vec/-5/0"
            );
        }
    }

    #[test]
    fn canonical_prefix_handles_bucket_and_filesystem_roots() {
        for root in ["s3://bucket/table/", "s3a://bucket/table"] {
            assert_eq!(
                canonical_index_prefix(root, "p=1", 3, IndexKind::Vector, "vec").unwrap(),
                "table/_vector_index/vec/p=1/3"
            );
        }
        for root in ["s3://bucket", "s3a://bucket/"] {
            assert_eq!(
                canonical_index_prefix(root, "-5", 3, IndexKind::Text, "body").unwrap(),
                "_text_index/body/-5/3"
            );
        }
        assert_eq!(
            canonical_index_prefix("file:///", "-5", 0, IndexKind::Vector, "vec")
                .unwrap(),
            "/_vector_index/vec/-5/0"
        );
    }

    #[test]
    fn canonical_prefix_rejects_ambiguous_descriptors_and_column_paths() {
        for partition in ["p=a,b", "p=1,", "=value", "p=a/../b"] {
            assert!(
                canonical_index_prefix(
                    "/tmp/table",
                    partition,
                    0,
                    IndexKind::Vector,
                    "vec"
                )
                .is_err()
            );
        }
        for column in ["", ".", "..", "vec/other", "vec\\other"] {
            assert!(
                canonical_index_prefix("/tmp/table", "-5", 0, IndexKind::Vector, column)
                    .is_err()
            );
        }
    }

    #[test]
    fn derive_prefixes_from_local_files() {
        let files = vec![
            "/tmp/table/part=1/part-x_0.parquet".to_string(),
            "/tmp/table/part=1/part-y_0.parquet".to_string(),
        ];
        let prefixes =
            derive_index_prefixes(&files, "/tmp/table", IndexKind::Vector, "vec");
        assert_eq!(
            prefixes,
            vec![("/tmp/table/_vector_index/vec/part=1/0".into(), 0)]
        );
    }

    #[test]
    fn old_and_new_compaction_files_share_canonical_shards() {
        for partition in ["-5", "p=compactdir1,q=compact_123"] {
            let partition_path = if partition == "-5" {
                String::new()
            } else {
                format!("{}/", partition.replace(',', "/"))
            };
            for root in [
                "/tmp/table",
                "file:///tmp/table",
                "s3://bucket/table",
                "s3a://bucket/table",
            ] {
                let mut files = Vec::new();
                for physical in [
                    "",
                    "compact_1700000000000/",
                    "compactdir1/",
                    "compactdir12/",
                    "compactdir2/compact_1700000000001/",
                ] {
                    files.push(format!(
                        "{root}/{physical}{partition_path}part-x_0.parquet"
                    ));
                    files.push(format!(
                        "{root}/{physical}{partition_path}part-y_3.vortex"
                    ));
                }
                assert_eq!(
                    derive_index_prefixes(&files, root, IndexKind::Vector, "vec"),
                    vec![
                        (
                            canonical_index_prefix(
                                root,
                                partition,
                                0,
                                IndexKind::Vector,
                                "vec"
                            )
                            .unwrap(),
                            0
                        ),
                        (
                            canonical_index_prefix(
                                root,
                                partition,
                                3,
                                IndexKind::Vector,
                                "vec"
                            )
                            .unwrap(),
                            3
                        ),
                    ]
                );
                files.reverse();
                assert_eq!(
                    derive_index_prefixes(&files, root, IndexKind::Vector, "vec").len(),
                    2
                );
            }
        }
    }

    #[test]
    fn derive_prefixes_respects_root_and_bucket_boundaries() {
        let files = vec![
            "s3://bucket/table2/part-x_0.parquet".into(),
            "s3://bucket2/table/part-x_0.parquet".into(),
            "s3a://bucket/table/part-x_0.parquet".into(),
            "s3://bucket/table/../other/part-x_0.parquet".into(),
            "file:///table/part-x_0.parquet".into(),
        ];
        assert_eq!(
            derive_index_prefixes(&files, "s3://bucket/table/", IndexKind::Vector, "vec"),
            vec![("table/_vector_index/vec/-5/0".into(), 0)]
        );
        assert!(
            derive_index_prefixes(
                &["/tmp/table2/part-x_0.parquet".into()],
                "/tmp/table",
                IndexKind::Vector,
                "vec"
            )
            .is_empty()
        );
    }

    #[test]
    fn derive_prefixes_handles_s3_bucket_root_and_legacy_schemeless_root() {
        let files = vec!["s3a://bucket/part-x_0.parquet".into()];
        assert_eq!(
            derive_index_prefixes(&files, "s3://bucket", IndexKind::Vector, "vec"),
            vec![("_vector_index/vec/-5/0".into(), 0)]
        );
        let files = vec!["s3://bucket/table/p=1/part-x_0.parquet".into()];
        for root in ["bucket/table", "table"] {
            assert_eq!(
                derive_index_prefixes(&files, root, IndexKind::Vector, "vec"),
                vec![("table/_vector_index/vec/p=1/0".into(), 0)]
            );
        }
    }

    #[test]
    fn legacy_derivation_only_strips_leading_numeric_maintenance_components() {
        let files = vec![
            "/tmp/table/p=compactdir1/compactdir2/part-x_0.parquet".into(),
            "/tmp/table/compactdir/part-x_0.parquet".into(),
            "/tmp/table/compactdir1suffix/part-x_0.parquet".into(),
            "/tmp/table/compact_timestamp/part-x_0.parquet".into(),
        ];
        let prefixes =
            derive_index_prefixes(&files, "/tmp/table", IndexKind::Vector, "vec");
        assert_eq!(prefixes.len(), 4);
        assert_eq!(
            prefixes[0].0,
            "/tmp/table/_vector_index/vec/p=compactdir1/compactdir2/0"
        );
        assert_eq!(prefixes[1].0, "/tmp/table/_vector_index/vec/compactdir/0");
        assert_eq!(
            prefixes[2].0,
            "/tmp/table/_vector_index/vec/compactdir1suffix/0"
        );
        assert_eq!(
            prefixes[3].0,
            "/tmp/table/_vector_index/vec/compact_timestamp/0"
        );
    }

    #[test]
    fn prefixes_use_the_kind_directory() {
        let files = vec!["/tmp/table/part-x_3.parquet".into()];
        let prefixes =
            derive_index_prefixes(&files, "/tmp/table", IndexKind::Text, "body");
        assert_eq!(prefixes[0].0, "/tmp/table/_text_index/body/-5/3");
    }

    #[test]
    fn shard_prefix_falls_back_without_bucket_ids() {
        let files = vec!["/tmp/table/part-x.parquet".into()];
        assert_eq!(
            shard_index_prefix(&files, IndexKind::Vector, "vec"),
            "_vector_index/vec/-5/0/"
        );
    }

    #[test]
    fn rootless_shard_prefix_preserves_parent_instead_of_guessing_table_root() {
        let files = vec!["s3://bucket/table/compactdir1/p=1/part-x_3.parquet".into()];
        assert_eq!(
            shard_index_prefix(&files, IndexKind::Vector, "vec"),
            "table/compactdir1/p=1/_vector_index/vec/-5/3"
        );
    }
}
