// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Gateway configuration (TOML).

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde::Deserialize;

fn default_listen() -> String {
    "0.0.0.0:9200".to_string()
}

fn default_version() -> String {
    "8.19.6".to_string()
}

fn default_namespace() -> String {
    "default".to_string()
}

fn default_true() -> bool {
    true
}

/// Legacy deferred-only write mode, kept for configuration compatibility.
///
/// Writes commit data first and searches scan not-yet-indexed files.  The
/// unified `lakesoul index_maintenance` runner owns the actual catch-up (see
/// [`IndexMaintenanceExecutor`]); this enum no longer schedules anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexBuildMode {
    /// Commit data only and run background index maintenance (default).
    ///
    /// The historical `"inline"` value is accepted as an alias: it no longer
    /// builds synchronously, matching the deferred-only contract.
    #[default]
    #[serde(alias = "inline")]
    Deferred,
}

/// Who runs the gateway's deferred text/vector maintenance.
///
/// The gateway no longer carries its own text-only catch-up loop: both index
/// kinds are owned by the same unified `lakesoul index_maintenance` command
/// that `pg_endpoint` and standalone deployments use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexMaintenanceExecutor {
    /// Supervise one local `lakesoul index_maintenance` child (default).
    #[default]
    Local,
    /// Leave maintenance to an externally managed `lakesoul index_maintenance`.
    External,
    /// Do not run automatic maintenance.
    Off,
}

fn default_index_build_interval() -> u64 {
    15
}

fn default_hash_bucket_num() -> usize {
    4
}

fn default_nprobe() -> usize {
    64
}

fn default_tokenizer() -> String {
    "jieba".to_string()
}

fn default_content_column() -> String {
    "content".to_string()
}

fn default_embedding_column() -> String {
    "embedding".to_string()
}

/// Root configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct GatewayConfig {
    #[serde(default)]
    pub server: ServerConfig,
    pub lakesoul: LakesoulConfig,
    #[serde(default)]
    pub defaults: IndexDefaults,
    /// Pre-declared indexes; optional when dynamic indexes are enabled.
    #[serde(default)]
    pub indexes: Vec<IndexConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    /// Listen address, e.g. `0.0.0.0:9200`.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Version reported by `GET /`; this decides which WeKnora ES driver
    /// (v7 keyword-only or v8) a DB store binds to.
    #[serde(default = "default_version")]
    pub version: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            version: default_version(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct LakesoulConfig {
    /// Namespace holding the gateway's tables.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Prefix for tables without an explicit `path`
    /// (e.g. `s3://bucket/lakesoul` or `file:///var/lib/lakesoul`).
    pub warehouse_prefix: Option<String>,
    pub endpoint: Option<String>,
    pub s3_bucket: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    #[serde(default)]
    pub s3_virtual_host_style: bool,
    /// Create/validate the declared tables at startup.
    #[serde(default = "default_true")]
    pub provision_on_start: bool,
}

impl Default for LakesoulConfig {
    fn default() -> Self {
        Self {
            namespace: default_namespace(),
            warehouse_prefix: None,
            endpoint: None,
            s3_bucket: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_virtual_host_style: false,
            provision_on_start: true,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct IndexDefaults {
    /// Automatic text/vector maintenance is deferred-only.  Kept for
    /// configuration compatibility; the unified maintenance runner owns the
    /// catch-up schedule.
    #[serde(default)]
    pub index_build: IndexBuildMode,
    /// Legacy deferred build period, seconds.  Kept for configuration
    /// compatibility; ignored by the unified maintenance runner.
    #[serde(default = "default_index_build_interval")]
    pub index_build_interval_secs: u64,
    /// Who owns deferred text/vector maintenance: `local` (default)
    /// supervises one `lakesoul index_maintenance` child, `external` leaves
    /// it to an operator-managed process, and `off` disables it.
    #[serde(default)]
    pub index_maintenance_executor: IndexMaintenanceExecutor,
    /// Path to the `lakesoul` binary for the local executor.  Defaults to the
    /// `LAKESOUL_INDEX_MAINTENANCE_BIN` environment variable, then a sibling
    /// `lakesoul` next to this binary, then `lakesoul` on `PATH`.
    #[serde(default)]
    pub index_maintenance_bin: Option<PathBuf>,
    #[serde(default = "default_hash_bucket_num")]
    pub hash_bucket_num: usize,
    #[serde(default = "default_tokenizer")]
    pub tokenizer: String,
    #[serde(default = "default_true")]
    pub with_positions: bool,
    /// IVF clusters probed per shard for vector search.
    #[serde(default = "default_nprobe")]
    pub nprobe: usize,
    /// Provision indexes created by `PUT /{index}` on first write instead of
    /// rejecting indexes that are not declared in this file.  The first
    /// written document's embedding length fixes the vector dimension; an
    /// index whose table already exists is rediscovered from metadata after a
    /// restart.
    #[serde(default = "default_true")]
    pub dynamic_indexes: bool,
    /// Content column of a dynamically provisioned index.
    #[serde(default = "default_content_column")]
    pub content_column: String,
    /// Embedding column of a dynamically provisioned index.
    #[serde(default = "default_embedding_column")]
    pub embedding_column: String,
}

impl Default for IndexDefaults {
    fn default() -> Self {
        Self {
            index_build: IndexBuildMode::default(),
            index_build_interval_secs: default_index_build_interval(),
            index_maintenance_executor: IndexMaintenanceExecutor::default(),
            index_maintenance_bin: None,
            hash_bucket_num: default_hash_bucket_num(),
            tokenizer: default_tokenizer(),
            with_positions: default_true(),
            nprobe: default_nprobe(),
            dynamic_indexes: true,
            content_column: default_content_column(),
            embedding_column: default_embedding_column(),
        }
    }
}

/// One Elasticsearch index backed by one LakeSoul table.
#[derive(Debug, Clone, Deserialize)]
pub struct IndexConfig {
    /// Elasticsearch index name (must match the WeKnora store's index_name).
    pub name: String,
    /// LakeSoul table name; defaults to the index name.
    pub table: Option<String>,
    /// Table storage path; defaults to `{warehouse_prefix}/{table}`.
    pub path: Option<String>,
    /// Embedding dimension.  When unset the index is keyword-only.
    pub dim: Option<usize>,
    pub hash_bucket_num: Option<usize>,
    pub tokenizer: Option<String>,
    pub with_positions: Option<bool>,
    /// IVF clusters probed per shard for vector search.
    pub nprobe: Option<usize>,
    #[serde(default = "default_content_column")]
    pub content_column: String,
    #[serde(default = "default_embedding_column")]
    pub embedding_column: String,
    /// Additional vector columns beyond the `dim` / `embedding_column`
    /// shorthand.  Each one is indexed with the same parameters and its
    /// vectors are normalized on write like the primary column.
    #[serde(default)]
    pub vectors: Vec<VectorColumnConfig>,
}

/// One additional vector column declared by an index.
#[derive(Debug, Clone, Deserialize)]
pub struct VectorColumnConfig {
    /// Column name in the LakeSoul table (and the `_source` field).
    pub column: String,
    /// Embedding dimension of this column.
    pub dim: usize,
}

impl IndexConfig {
    pub fn table_name(&self) -> &str {
        self.table.as_deref().unwrap_or(&self.name)
    }

    /// Declared vector columns in schema order: the `dim`/`embedding_column`
    /// shorthand first, then the extra `vectors` entries.  An empty list is a
    /// keyword-only index.
    pub fn vector_columns(&self) -> Vec<(&str, usize)> {
        let mut columns: Vec<(&str, usize)> = Vec::new();
        if let Some(dim) = self.dim {
            columns.push((self.embedding_column.as_str(), dim));
        }
        for extra in &self.vectors {
            if !columns.iter().any(|(column, _)| *column == extra.column) {
                columns.push((extra.column.as_str(), extra.dim));
            }
        }
        columns
    }
}

impl GatewayConfig {
    /// Load and validate a TOML configuration file.
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path.as_ref())?;
        let config: Self = toml::from_str(&raw)?;
        config.validate()?;
        Ok(config)
    }

    /// Validate index declarations.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.indexes.is_empty() && !self.defaults.dynamic_indexes {
            anyhow::bail!(
                "at least one [[indexes]] entry is required unless \
                 defaults.dynamic_indexes is enabled"
            );
        }
        if self.defaults.content_column.trim().is_empty() {
            anyhow::bail!("defaults.content_column must not be empty");
        }
        if self.defaults.embedding_column.trim().is_empty() {
            anyhow::bail!("defaults.embedding_column must not be empty");
        }
        let mut names = HashSet::new();
        for index in &self.indexes {
            if !is_valid_index_name(&index.name) {
                anyhow::bail!(
                    "invalid index name '{}': an index name must start with a \
                     letter and contain only letters, digits, '_' and '-'",
                    index.name
                );
            }
            if !names.insert(index.name.clone()) {
                anyhow::bail!("duplicate index declaration '{}'", index.name);
            }
            if let Some(dim) = index.dim
                && dim == 0
            {
                anyhow::bail!("index '{}': dim must be > 0", index.name);
            }
            let buckets = index
                .hash_bucket_num
                .unwrap_or(self.defaults.hash_bucket_num);
            if !(1..=64).contains(&buckets) {
                anyhow::bail!(
                    "index '{}': hash_bucket_num must be between 1 and 64, got {buckets}",
                    index.name
                );
            }
            if index.content_column.trim().is_empty() {
                anyhow::bail!("index '{}': content_column must not be empty", index.name);
            }
            if index.embedding_column.trim().is_empty() {
                anyhow::bail!(
                    "index '{}': embedding_column must not be empty",
                    index.name
                );
            }
            let mut declared: Vec<&str> = Vec::new();
            if index.dim.is_some() {
                declared.push(index.embedding_column.as_str());
            }
            for extra in &index.vectors {
                if extra.column.trim().is_empty() {
                    anyhow::bail!(
                        "index '{}': a vector column name must not be empty",
                        index.name
                    );
                }
                if extra.dim == 0 {
                    anyhow::bail!(
                        "index '{}': vector column '{}' must have dim > 0",
                        index.name,
                        extra.column
                    );
                }
                if declared.contains(&extra.column.as_str()) {
                    anyhow::bail!(
                        "index '{}': duplicate vector column '{}'",
                        index.name,
                        extra.column
                    );
                }
                declared.push(extra.column.as_str());
            }
        }
        Ok(())
    }
}

/// Elasticsearch index name rules used by the client
/// (`^[a-zA-Z][a-zA-Z0-9_-]{0,127}$`).
pub fn is_valid_index_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() => {}
        _ => return false,
    }
    name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

#[cfg(test)]
mod tests {
    use super::{IndexBuildMode, IndexDefaults};

    #[test]
    fn legacy_inline_index_build_is_deferred() {
        let inline: IndexDefaults = toml::from_str("index_build = \"inline\"")
            .expect("legacy configs must still deserialize");
        assert_eq!(inline.index_build, IndexBuildMode::Deferred);
        let deferred: IndexDefaults = toml::from_str("index_build = \"deferred\"")
            .expect("deferred config deserializes");
        assert_eq!(deferred.index_build, IndexBuildMode::Deferred);
        assert!(
            toml::from_str::<IndexDefaults>("index_build = \"bogus\"").is_err(),
            "unknown modes must remain rejected"
        );
    }

    #[test]
    fn legacy_index_build_interval_is_accepted_and_ignored() {
        let defaults: IndexDefaults = toml::from_str("index_build_interval_secs = 90")
            .expect("legacy interval must deserialize");
        assert_eq!(defaults.index_build_interval_secs, 90);
    }
}
