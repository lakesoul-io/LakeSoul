// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Shared index resolution helpers for the PyO3 bindings.
//!
//! The caller-side reader passes `{kind}_search_*` options; this module
//! resolves the index commits behind the data files from the metadata
//! catalog and holds reader leases for them, so the native reader can search
//! without any catalog access of its own.

use std::sync::Arc;
use std::time::Duration;

use lakesoul_common::IndexKind;
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::index::IndexLease;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::options::requests_for_kind;
use lakesoul_metadata::index_catalog::{CatalogSegment, IndexCatalog, IndexCommitView};

/// Find an option by key in the reader option list.
pub(crate) fn option_value<'a>(
    options: &'a Option<Vec<(String, String)>>,
    key: &str,
) -> Option<&'a str> {
    options
        .as_ref()?
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

/// TTL of a reader lease; env `LAKESOUL_INDEX_LEASE_TTL_SECS` (with the
/// legacy vector-specific variable as fallback).
pub(crate) fn lease_ttl() -> Duration {
    let seconds = std::env::var("LAKESOUL_INDEX_LEASE_TTL_SECS")
        .ok()
        .or_else(|| std::env::var("LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS").ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(300);
    Duration::from_secs(seconds)
}

/// Lease owner identity: `hostname:pid`.
pub(crate) fn lease_owner() -> String {
    format!(
        "{}:{}",
        std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string()),
        std::process::id()
    )
}

/// Parent directory of a data file URL, scheme preserved.
pub(crate) fn derive_prefix_from_url(url: &str) -> String {
    let url = url.trim_end_matches('/');
    // file:// URL: use path-based parent
    if let Some(rest) = url.strip_prefix("file://") {
        return std::path::Path::new(rest)
            .parent()
            .and_then(|p| p.to_str())
            .map(|s| format!("file://{}", s))
            .unwrap_or_else(|| url.to_string());
    }
    // s3:// or s3a:// URL: find parent directory after the bucket
    for scheme in &["s3://", "s3a://"] {
        if let Some(rest) = url.strip_prefix(scheme) {
            // rest = "bucket/prefix/file.parquet" or just "bucket/file.parquet"
            let parts: Vec<&str> = rest.splitn(2, '/').collect();
            if parts.len() < 2 {
                // Just bucket, no path — return scheme + bucket
                return format!("{}{}", scheme, rest);
            }
            let bucket = parts[0]; // "bucket"
            let path = parts[1]; // "prefix/file.parquet" or "file.parquet"
            return match std::path::Path::new(path).parent().and_then(|p| p.to_str()) {
                Some(parent) if !parent.is_empty() => {
                    format!("{}{}/{}", scheme, bucket, parent)
                }
                _ => format!("{}{}", scheme, bucket),
            };
        }
    }
    // Fallback for unknown schemes
    url.to_string()
}

/// Select the same vector requests that the native reader will execute.
pub(crate) fn vector_search_columns(options: &Option<Vec<(String, String)>>) -> Vec<String> {
    let config = options
        .iter()
        .flatten()
        .filter(|(key, _)| key.starts_with("vector_search_"))
        .fold(LakeSoulIOConfigBuilder::new(), |builder, (key, value)| {
            builder.with_option(key, value)
        })
        .build();
    requests_for_kind(&config, IndexKind::Vector)
        .into_iter()
        .map(|request| request.column)
        .collect()
}

fn vector_search_prefixes(file_urls: &[String], columns: &[String]) -> Vec<String> {
    if columns.is_empty() {
        return Vec::new();
    }
    let Some(first) = file_urls.first() else {
        return Vec::new();
    };
    let table_prefix = derive_prefix_from_url(first);
    let mut prefixes = columns
        .iter()
        .flat_map(|column| {
            lakesoul_io::index::prefix::derive_index_prefixes(
                file_urls,
                &table_prefix,
                IndexKind::Vector,
                column,
            )
            .into_iter()
            .map(|(prefix, _)| prefix)
        })
        .collect::<Vec<_>>();
    prefixes.sort();
    prefixes.dedup();
    prefixes
}

/// Strict vector-only resolution. A lease failure never leaves an injectable
/// resolved view behind. Retry rebuilds the full view set without metadata caches.
pub(crate) async fn resolve_pinned_vector_shards<C>(
    catalog: &IndexCatalog<lakesoul_metadata::index_catalog::VectorSegmentEntry>,
    file_urls: &[String],
    columns: &[String],
    identity: Option<&lakesoul_io::vector::search::VectorShardIdentity>,
    to_segments: C,
) -> crate::Result<(Vec<ResolvedIndex>, Vec<Arc<IndexLease>>)>
where
    C: Fn(
        &IndexCommitView<lakesoul_metadata::index_catalog::VectorSegmentEntry>,
    ) -> Option<serde_json::Value>,
{
    let mut prefixes = vector_search_prefixes(file_urls, columns);
    // A caller that knows the trusted (table root, logical partition, bucket)
    // identity can point at the canonical proof-published layout. Keep the
    // file-derived prefix too so legacy partitioned indexes remain readable.
    if let Some(identity) = identity {
        for column in columns {
            if let Ok(prefix) = identity.prefix_for_column(column) {
                prefixes.push(prefix);
            }
        }
        prefixes.sort();
        prefixes.dedup();
    }
    if prefixes.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    for attempt in 0..2 {
        let views = if attempt == 0 {
            catalog
                .resolve_cached_many(&prefixes)
                .await
                .map_err(|error| rootcause::report!(error))?
        } else {
            let mut fresh = std::collections::HashMap::new();
            for prefix in &prefixes {
                let view = catalog
                    .resolve_vector_primary(prefix)
                    .await
                    .map_err(|error| rootcause::report!(error))?;
                fresh.insert(prefix.clone(), view.map(Arc::new));
            }
            fresh
        };
        let pins = views
            .iter()
            .filter_map(|(prefix, view)| view.as_ref().map(|view| (prefix.clone(), view.commit_id)))
            .collect::<Vec<_>>();
        let guard = match catalog
            .acquire_pinned_read_views(&pins, &lease_owner())
            .await
        {
            Ok(guard) => Arc::new(guard),
            Err(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(_)) if attempt == 0 => {
                continue;
            }
            Err(error) => return Err(rootcause::report!(error).into()),
        };
        guard
            .ensure_valid()
            .map_err(|error| rootcause::report!(error))?;
        let mut shards = Vec::new();
        for prefix in &prefixes {
            let Some(view) = views.get(prefix).and_then(Option::as_ref) else {
                continue;
            };
            let segments = to_segments(view).ok_or_else(|| {
                rootcause::report!("failed to serialize pinned vector index at '{prefix}'")
            })?;
            shards.push(ResolvedIndex {
                kind: IndexKind::Vector,
                index_prefix: prefix.clone(),
                commit_id: view.commit_id,
                generation: view.generation,
                version: view.version,
                header: view.header.clone(),
                segments,
                mutation_head: view.mutation_head.clone(),
                mutation_records: view.mutation_records,
            });
        }
        if shards.is_empty() {
            return Ok((shards, Vec::new()));
        }
        let validate = Arc::clone(&guard);
        let cancellation = Arc::clone(&guard);
        let lease = IndexLease::new_checked(
            guard,
            move || {
                validate
                    .ensure_valid()
                    .map_err(|error| rootcause::report!(error).into())
            },
            move || {
                let guard = Arc::clone(&cancellation);
                async move { guard.cancelled().await }
            },
        );
        return Ok((shards, vec![Arc::new(lease)]));
    }
    unreachable!("bounded vector pin attempts return on their final iteration")
}

/// Legacy generic resolver, retained unchanged for Text. Vector readers use
/// `resolve_pinned_vector_shards` so lease failure cannot inject stale views.
pub(crate) async fn resolve_index_shards<S, C>(
    kind: IndexKind,
    catalog: &IndexCatalog<S>,
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    to_segments: C,
) -> (Vec<ResolvedIndex>, Vec<Arc<IndexLease>>)
where
    S: CatalogSegment,
    C: Fn(&IndexCommitView<S>) -> Option<serde_json::Value>,
{
    let column_key = format!("{}_column", kind.option_prefix());
    let query_key = format!("{}_query", kind.option_prefix());
    let requests_key = format!("{}_requests", kind.option_prefix());
    // Several columns may be searched in one scan (`{kind}_search_requests`
    // JSON list); every requested column gets its shards resolved.  The
    // single-column shorthand still requires its query option.
    let mut columns: Vec<String> = option_value(options, &requests_key)
        .and_then(|raw| serde_json::from_str::<Vec<serde_json::Value>>(raw).ok())
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    entry
                        .get("column")
                        .and_then(|value| value.as_str())
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some(column) = option_value(options, &column_key)
        && option_value(options, &query_key).is_some()
        && !columns.iter().any(|c| c == column)
    {
        columns.push(column.to_string());
    }
    if columns.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let Some(first) = file_urls.first() else {
        return (Vec::new(), Vec::new());
    };
    let table_prefix = derive_prefix_from_url(first);
    let mut prefixes = Vec::new();
    for column in &columns {
        prefixes.extend(
            lakesoul_io::index::prefix::derive_index_prefixes(
                file_urls,
                &table_prefix,
                kind,
                column,
            )
            .into_iter()
            .map(|(prefix, _bucket)| prefix),
        );
    }
    let mut seen = std::collections::HashSet::new();
    let mut shards = Vec::with_capacity(prefixes.len());
    let mut leases = Vec::with_capacity(prefixes.len());
    for index_prefix in prefixes {
        if !seen.insert(index_prefix.clone()) {
            continue;
        }
        let view = match catalog.resolve_cached(&index_prefix).await {
            Ok(Some(view)) => view,
            Ok(None) => continue,
            Err(error) => {
                log::warn!("failed to resolve {kind} index at '{index_prefix}': {error}");
                continue;
            }
        };
        match catalog
            .acquire_lease(&index_prefix, lease_ttl(), &lease_owner())
            .await
        {
            Ok(Some(handle)) => leases.push(Arc::new(IndexLease::new(handle))),
            Ok(None) => {}
            Err(error) => {
                log::warn!("failed to lease {kind} index at '{index_prefix}': {error}");
            }
        }
        let Some(segments) = to_segments(&view) else {
            log::warn!("failed to serialize {kind} index segments at '{index_prefix}'");
            continue;
        };
        shards.push(ResolvedIndex {
            kind,
            index_prefix,
            commit_id: view.commit_id,
            generation: view.generation,
            version: view.version,
            header: view.header,
            segments,
            mutation_head: view.mutation_head.clone(),
            mutation_records: view.mutation_records,
        });
    }
    (shards, leases)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_pin_columns_follow_native_request_precedence() {
        const LIST: &str = "vector_search_requests";
        const COLUMN: &str = "vector_search_column";
        const QUERY: &str = "vector_search_query";
        let cases: &[(&[(&str, &str)], &[&str])] = &[
            (&[], &[]),
            (&[(COLUMN, "vec")], &[]),
            (&[(LIST, "invalid json")], &[]),
            (&[(LIST, r#"[{"column":"vec"}]"#)], &[]),
            (&[(LIST, "[]")], &[]),
            (&[(COLUMN, "vec"), (QUERY, "1,2")], &["vec"]),
            (
                &[
                    (LIST, r#"[{"column":"unused"}]"#),
                    (COLUMN, "vec"),
                    (QUERY, "1,2"),
                ],
                &["vec"],
            ),
            (&[(LIST, "[]"), (COLUMN, "vec"), (QUERY, "1,2")], &["vec"]),
            (
                &[
                    (LIST, r#"[{"column":"vec","query":"1,2"}]"#),
                    (COLUMN, "unused"),
                    (QUERY, "0,0"),
                ],
                &["vec"],
            ),
        ];
        for (vector_options, expected) in cases {
            let options = Some(
                vector_options
                    .iter()
                    .copied()
                    .chain([("text_search_column", "body"), ("text_search_query", "fox")])
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                    .collect(),
            );
            let columns = vector_search_columns(&options);
            assert_eq!(
                columns.iter().map(String::as_str).collect::<Vec<_>>(),
                *expected,
                "{options:?}"
            );
            let prefixes = vector_search_prefixes(
                &["file:///tmp/table/part-a_0.parquet".to_owned()],
                &columns,
            );
            if expected.is_empty() {
                assert!(prefixes.is_empty());
            } else {
                assert_eq!(prefixes, ["/tmp/table/_vector_index/vec/-5/0"]);
            }
        }
    }
}
