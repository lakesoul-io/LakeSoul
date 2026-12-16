// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Vector index configuration and build entry points.
//!
//! A table enables vector search by storing a `vector_index_columns` table
//! property — a JSON array of index configurations.  Vector maintenance is
//! **deferred-only**: the write path commits data and never builds or rebuilds
//! the index.  A maintenance worker (or the explicit entry points in this
//! module, e.g. [`auto_build_vector_index`] used for deferred catch-up and
//! [`rebuild_vector_index`] for a one-shot retrain) builds one IVF+RaBitQ index
//! shard per `(partition, hash bucket)` from the recorded data files.
//!
//! The kind-agnostic parts (config parsing, shard grouping, delta/rebuild
//! planning, committing and GC) live in [`crate::index`].
//!
//! # Rebuilds
//!
//! Incremental builds append vectors to the centroids trained at the initial
//! build, so after enough deltas the centroids no longer match the (growing)
//! data distribution.  The maintenance worker tracks durable mutation entries
//! and retrains a shard (fresh k-means over all of its data files, new
//! generation) once `changed_rows / live_rows` crosses
//! `shard_max_delta_ratio`; explicit incremental builds still use the
//! per-cluster `delta_vectors / base_vectors > max_delta_ratio` rule.

use futures::future::LocalBoxFuture;
use lakesoul_common::misc::SecretMap;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use uuid::Uuid;

use lakesoul_common::IndexKind;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::prefix::{canonical_index_prefix, shard_index_prefix};
use lakesoul_io::vector::builder::{ShardBuildOutcome, VectorShardIndexBuilder};
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, VectorCatalog, VectorGcAdmissionOwner,
    VectorSegmentEntry, normalize_index_prefix,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path, source_file_bucket,
};
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_vector::vector_commit::{
    commit_vector_build, commit_vector_build_with_source,
};
use lakesoul_vector::{
    IndexStore, Metric, RabitqError, RotatorType, SegmentEntry, VectorIndexConfig,
};
use rootcause::{bail, report};
use tracing::warn;

use crate::Result;
use crate::index::build::{group_files_by_shard, group_shard_files, plan_shard_build};
use crate::index::config::{
    IndexTableConfig, index_columns_to_json, parse_index_columns,
    parse_index_from_table_properties,
};

use crate::index::store_for_files;

pub use crate::index::gc::DEFAULT_GC_GRACE_SECONDS;

/// Property key holding the vector index configurations (JSON).
pub const VECTOR_INDEX_COLUMNS_KEY: &str = IndexKind::Vector.property_key();

/// Monotonic table-property generation bumped by every drop/re-declare.
/// Snapshot caches include it in their key, so a stale plan cannot reuse an
/// index from before a drop even when its file set is unchanged.
pub const VECTOR_INDEX_EPOCH_KEY: &str = "vector_index_epoch";

/// Whether the declared column currently has a usable index.  A drop with
/// `keep_declaration=true` sets it to false so the optimizer falls back to a
/// regular scan until a rebuild/redeclare sets it back to true.
pub const VECTOR_INDEX_AVAILABLE_KEY: &str = "vector_index_available";

/// Return whether the table declaration points at a usable index.
///
/// The explicit `vector_index_available` flag wins.  When it is absent (older
/// tables, or a declaration written before the flag existed) a deferred
/// declaration means no writer built the index yet, so it must be treated as
/// unavailable instead of silently taking the pushdown fast path on a shard
/// set with no commit.
pub fn vector_index_available(properties: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(properties) else {
        return true;
    };
    if let Some(flag) = value
        .get(VECTOR_INDEX_AVAILABLE_KEY)
        .and_then(|value| value.as_bool())
    {
        return flag;
    }
    let deferred_or_off = ["vector_index_maintenance", "index_maintenance"]
        .iter()
        .filter_map(|key| value.get(*key).and_then(|value| value.as_str()))
        .any(|mode| {
            mode.eq_ignore_ascii_case("deferred") || mode.eq_ignore_ascii_case("off")
        });
    !deferred_or_off
}

/// Process-local view of whether a table's declared vector index is usable.
#[derive(Clone, Copy)]
struct VectorIndexAvailability {
    /// `vector_index_epoch` of the table properties this state came from.
    ///
    /// The epoch is persisted together with the availability flag and is
    /// bumped by every transition (drop with `keep_declaration`, re-declare,
    /// rebuild), so it orders snapshots of the same table.
    epoch: u64,
    available: bool,
}

/// Tables whose declaration exists but whose index is not usable yet.
///
/// Keyed by `table_id`: PostgreSQL custom schemas allow the same
/// `(namespace, table_name)` in several schemas, so a name key would let
/// `marts.t` mark `public.t` unavailable (or the other way round).
///
/// Every entry records the `vector_index_epoch` it was derived from.  A
/// provider is built from a table-metadata snapshot that may predate an
/// index build, so an observation of an older epoch must not overwrite the
/// state a build/redeclare has already published (writes and maintenance
/// build throw-away providers from the `LakeSoulTable` they were called on,
/// and those snapshots must not demote the planner's fast path).
static VECTOR_INDEX_AVAILABILITY: LazyLock<
    Mutex<HashMap<String, VectorIndexAvailability>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Record an authoritative availability transition.
///
/// `epoch` is the `vector_index_epoch` the caller persisted together with the
/// flag, so a concurrent, older transition cannot overwrite this state.
fn set_vector_index_available(table_id: &str, epoch: u64, available: bool) {
    apply_vector_index_availability(table_id, epoch, available)
}

/// Record the availability observed on a table-properties snapshot.
///
/// Unlike [`set_vector_index_available`] the snapshot may be stale; a state
/// recorded from a newer epoch wins.
pub fn observe_vector_index_available(table_id: &str, properties: &str) {
    let declares = serde_json::from_str::<serde_json::Value>(properties)
        .ok()
        .and_then(|value| value.get(VECTOR_INDEX_COLUMNS_KEY).cloned())
        .is_some_and(|value| match value {
            serde_json::Value::String(raw) => {
                let raw = raw.trim();
                !raw.is_empty() && raw != "[]"
            }
            serde_json::Value::Array(columns) => !columns.is_empty(),
            _ => true,
        });
    let available = vector_index_available(properties);
    let epoch = vector_index_epoch(properties);
    if !declares && available {
        // A table without a vector declaration never consults this state;
        // keep the map bounded by tables that can actually use it.  Only a
        // snapshot at least as new as the recorded state may forget it: a
        // stale provider must not erase a drop/redeclare tombstone.
        if let Ok(mut tables) = VECTOR_INDEX_AVAILABILITY.lock()
            && tables
                .get(table_id)
                .is_none_or(|state| state.epoch <= epoch)
        {
            tables.remove(table_id);
        }
        return;
    }
    apply_vector_index_availability(table_id, epoch, available);
}

fn apply_vector_index_availability(table_id: &str, epoch: u64, available: bool) {
    if let Ok(mut tables) = VECTOR_INDEX_AVAILABILITY.lock() {
        if tables
            .get(table_id)
            .is_some_and(|state| state.epoch > epoch)
        {
            return;
        }
        tables.insert(
            table_id.to_string(),
            VectorIndexAvailability { epoch, available },
        );
    }
}

/// Whether a table has a declaration but no usable index.
pub fn is_vector_index_unavailable(table_id: &str) -> bool {
    VECTOR_INDEX_AVAILABILITY
        .lock()
        .ok()
        .and_then(|tables| tables.get(table_id).map(|state| !state.available))
        .unwrap_or(false)
}

/// Read the vector-index epoch from a raw table-properties JSON string.
pub fn vector_index_epoch(properties: &str) -> u64 {
    serde_json::from_str::<serde_json::Value>(properties)
        .ok()
        .and_then(|value| value.get(VECTOR_INDEX_EPOCH_KEY).cloned())
        .and_then(|value| match value {
            serde_json::Value::Number(number) => number.as_u64(),
            serde_json::Value::String(raw) => raw.parse().ok(),
            _ => None,
        })
        .unwrap_or(0)
}

fn bump_epoch(object: &mut serde_json::Map<String, serde_json::Value>) -> u64 {
    let next = object
        .get(VECTOR_INDEX_EPOCH_KEY)
        .and_then(|value| match value {
            serde_json::Value::Number(number) => number.as_u64(),
            serde_json::Value::String(raw) => raw.parse().ok(),
            _ => None,
        })
        .unwrap_or(0)
        + 1;
    object.insert(
        VECTOR_INDEX_EPOCH_KEY.to_string(),
        serde_json::Value::Number(next.into()),
    );
    next
}

fn default_nlist() -> usize {
    256
}

fn default_sample_per_centroid() -> usize {
    lakesoul_vector::config::DEFAULT_SAMPLE_PER_CENTROID
}

fn default_total_bits() -> usize {
    7
}

fn default_metric() -> String {
    "L2".to_string()
}

fn default_rotator_type() -> String {
    "FhtKac".to_string()
}

fn default_seed() -> u64 {
    42
}

fn default_use_faster_config() -> bool {
    true
}

/// Vector-specific parameters of one `vector_index_columns` entry.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct VectorIndexParams {
    /// Vector dimension.
    pub dim: usize,
    /// Number of IVF clusters.
    #[serde(default = "default_nlist")]
    pub nlist: usize,
    /// k-means training vectors per centroid; reservoir capacity is
    /// `nlist * sample_per_centroid` (default 64).
    #[serde(default = "default_sample_per_centroid")]
    pub sample_per_centroid: usize,
    /// RaBitQ total bits (1-16).
    #[serde(default = "default_total_bits")]
    pub total_bits: usize,
    /// Distance metric: `"L2"` or `"IP"`.
    #[serde(default = "default_metric")]
    pub metric: String,
    /// Rotation: `"FhtKac"` or `"Matrix"`.
    #[serde(default = "default_rotator_type")]
    pub rotator_type: String,
    /// Random seed.
    #[serde(default = "default_seed")]
    pub seed: u64,
    /// Fast quantization mode.
    #[serde(default = "default_use_faster_config")]
    pub use_faster_config: bool,
}

/// One entry of the `vector_index_columns` table property (JSON).
pub type VectorIndexTableConfig = IndexTableConfig<VectorIndexParams>;

impl IndexTableConfig<VectorIndexParams> {
    /// Convert into the native vector index configuration.
    pub fn to_vector_index_config(&self) -> Result<VectorIndexConfig> {
        let metric = match self.params.metric.to_uppercase().as_str() {
            "L2" => Metric::L2,
            "IP" | "INNERPRODUCT" => Metric::InnerProduct,
            other => bail!("unsupported vector index metric: {other}"),
        };
        let rotator_type = match self.params.rotator_type.to_lowercase().as_str() {
            "fhtkac" => RotatorType::FhtKacRotator,
            "matrix" => RotatorType::MatrixRotator,
            other => bail!("unsupported vector index rotator type: {other}"),
        };
        Ok(VectorIndexConfig {
            column_name: self.column.clone(),
            dim: self.params.dim,
            nlist: self.params.nlist,
            sample_per_centroid: self.params.sample_per_centroid,
            total_bits: self.params.total_bits,
            metric,
            rotator_type,
            seed: self.params.seed,
            use_faster_config: self.params.use_faster_config,
            rebuild_mode: self.management.rebuild_mode.to_lowercase(),
            max_delta_ratio: self.management.max_delta_ratio,
        })
    }
}

/// Serialize configurations into the `vector_index_columns` property value.
pub fn vector_index_columns_to_json(configs: &[VectorIndexTableConfig]) -> String {
    index_columns_to_json(configs)
}

/// Parse a `vector_index_columns` property value.
pub fn parse_vector_index_columns(
    raw: Option<&str>,
) -> Result<Vec<VectorIndexTableConfig>> {
    parse_index_columns(raw)
}

/// Extract the vector index configurations from a table's raw properties
/// JSON (the `TableInfo.properties` column).
pub fn parse_vector_index_from_table_properties(
    properties_json: &str,
) -> Result<Vec<VectorIndexTableConfig>> {
    parse_index_from_table_properties(properties_json, VECTOR_INDEX_COLUMNS_KEY)
}

/// Validate that a table schema can support the configured vector indexes,
/// before any metadata is created (mirrors the Python SDK).
///
/// Requires at least one non-null primary key column(s) — the index maps
/// search results back to primary-key values, and any key type the table can
/// store is accepted as long as its `arrow-row` encoding is available (also
/// composite keys) — and `FixedSizeList`/`List` of
/// `Float16`/`Float32`/`Float64` vector columns whose dimension matches the
/// configured `dim`.
/// Shard-level delta/base ratio of an already resolved commit.
pub(crate) fn shard_delta_ratio(
    stats: &[lakesoul_metadata::index_catalog::ClusterIndexStat],
) -> f32 {
    let base: u64 = stats.iter().map(|c| c.base_vectors as u64).sum();
    let delta: u64 = stats.iter().map(|c| c.delta_vectors as u64).sum();
    if base == 0 {
        0.0
    } else {
        delta as f32 / base as f32
    }
}

/// Auto-rebuild trigger: a single cluster drifting past `per_cluster_ratio`,
/// or uniform drift where the whole shard's delta/base ratio exceeds
/// `shard_ratio`. The shard-level term is size-independent and catches the
/// random/uniform drift pattern that the per-cluster ratio misses.
fn rebuild_triggered(
    stats: &[lakesoul_metadata::index_catalog::ClusterIndexStat],
    per_cluster_ratio: f32,
    shard_ratio: f32,
) -> bool {
    if stats
        .iter()
        .any(|cluster| cluster.delta_ratio() > per_cluster_ratio)
    {
        return true;
    }
    shard_ratio > 0.0 && shard_delta_ratio(stats) > shard_ratio
}

pub fn validate_vector_index_configs(
    configs: &[VectorIndexTableConfig],
    schema: &arrow::datatypes::Schema,
    primary_keys: &[String],
) -> Result<()> {
    use arrow::datatypes::DataType;
    if configs.is_empty() {
        return Ok(());
    }
    if primary_keys.is_empty() {
        bail!(
            "a vector index requires an id column: pass primary_keys=[...] \
             when creating a table with vector_index (the index maps search \
             results to primary key values)"
        );
    }
    // The index stores the arrow-Row encoding of the primary-key columns, so
    // build the encoder here to reject key types it cannot represent.
    let layout = lakesoul_io::index::key::KeyLayout::from_schema(schema, primary_keys)
        .map_err(|e| report!("invalid vector index primary key: {e}"))?;
    lakesoul_io::index::key::KeyCodec::new(layout)
        .map_err(|e| report!("invalid vector index primary key: {e}"))?;
    for config in configs {
        let column = &config.column;
        config.management.validate(IndexKind::Vector, column)?;
        // Only widths with an estimator kernel are accepted; anything else
        // would panic deep inside a search, so reject it here (table creation
        // and the Python SDK both run this validation).
        if !lakesoul_vector::rabitq::is_supported_total_bits(config.params.total_bits) {
            bail!(
                "vector index column '{column}': total_bits must be between 1 and 9 (got {})",
                config.params.total_bits
            );
        }
        if !(1..=lakesoul_vector::config::MAX_SAMPLE_PER_CENTROID)
            .contains(&config.params.sample_per_centroid)
        {
            bail!(
                "vector index column '{column}': sample_per_centroid must be in 1..={} (got {})",
                lakesoul_vector::config::MAX_SAMPLE_PER_CENTROID,
                config.params.sample_per_centroid
            );
        }
        let rotator = config.params.rotator_type.to_uppercase();
        if !matches!(rotator.as_str(), "FHTKAC" | "FHT" | "MATRIX") {
            bail!(
                "vector index column '{column}': rotator_type must be 'FhtKac' or 'Matrix'                  (got {})",
                config.params.rotator_type
            );
        }
        if rotator == "MATRIX" && config.params.dim % 16 != 0 {
            // The Matrix rotator's SIMD kernel requires an aligned dimension.
            bail!(
                "vector index column '{column}': rotator_type 'Matrix' requires dim to be                  a multiple of 16 (got {})",
                config.params.dim
            );
        }
        let Some(column_index) = schema.index_of(column).ok() else {
            bail!("vector index column '{column}' not found in table schema");
        };
        let data_type = schema.field(column_index).data_type();
        let (element_type, fixed_len) = match data_type {
            DataType::FixedSizeList(field, len) => {
                (field.data_type(), Some(*len as usize))
            }
            DataType::List(field) | DataType::LargeList(field) => {
                (field.data_type(), None)
            }
            other => {
                bail!(
                    "vector index column '{column}' must be FixedSizeList or List \
                     of Float16/Float32/Float64, got {other}"
                )
            }
        };
        match element_type {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {}
            other => bail!(
                "vector index column '{column}' elements must be \
                 Float16/Float32/Float64, got {other}"
            ),
        }
        if let Some(len) = fixed_len
            && config.params.dim != len
        {
            bail!(
                "vector index column '{column}' dim {} does not match schema \
                 FixedSizeList size {len}",
                config.params.dim
            );
        }
    }
    Ok(())
}

/// Options for `drop_vector_index`.
#[derive(Debug, Clone)]
pub struct DropVectorIndexOptions {
    /// Columns to drop; `None` means every column declared in
    /// `vector_index_columns`.  An empty vector is rejected.
    pub columns: Option<Vec<String>>,
    /// Drop only one partition's shards.  Requires `keep_declaration = true`
    /// because other partitions still use the declaration.
    pub partition_desc: Option<String>,
    /// Keep the `vector_index_columns` entry so a later write rebuilds it.
    pub keep_declaration: bool,
    /// Delete the `_vector_index/...` objects as well as the control plane.
    pub purge_files: bool,
    /// Only report what would be dropped.
    pub dry_run: bool,
    /// Do not fail when the index (or the column declaration) is absent.
    pub if_exists: bool,
    /// Protection period before deleting index objects.
    ///
    /// The control plane and caches are invalidated immediately; objects are
    /// kept for this long so readers that already resolved the old commit can
    /// finish.  `Duration::ZERO` deletes immediately.
    pub grace: std::time::Duration,
    /// Wait synchronously for object cleanup.  With `false`, the call returns
    /// after the control plane is removed and a background task finishes the
    /// object purge/GC; `drop_id` identifies the job.
    pub wait_for_cleanup: bool,
}

impl Default for DropVectorIndexOptions {
    fn default() -> Self {
        Self {
            columns: None,
            partition_desc: None,
            keep_declaration: false,
            purge_files: true,
            dry_run: false,
            if_exists: true,
            grace: std::time::Duration::ZERO,
            wait_for_cleanup: true,
        }
    }
}

/// Result of `drop_vector_index`.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct DropVectorIndexReport {
    pub table_name: String,
    pub namespace: String,
    pub columns: Vec<String>,
    pub partitions: Vec<String>,
    pub shards_dropped: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    pub declaration_removed: bool,
    pub dry_run: bool,
    /// Table `vector_index_epoch` after the property update.
    pub epoch: u64,
    /// State machine id for deferred/background cleanup.
    pub drop_id: Option<String>,
    /// `completed`, `tombstone_retained`, or `deferred`.
    pub cleanup: String,
}

fn target_columns(
    configured: &BTreeSet<String>,
    requested: Option<Vec<String>>,
) -> Result<Vec<String>> {
    match requested {
        Some(columns) if columns.is_empty() => {
            bail!("columns must not be empty when specified")
        }
        Some(columns) => {
            let mut seen = BTreeSet::new();
            Ok(columns
                .into_iter()
                .filter(|column| seen.insert(column.clone()))
                .collect())
        }
        None => Ok(configured.iter().cloned().collect()),
    }
}

fn properties_with_vector_configs(
    properties: &str,
    configs: &[VectorIndexTableConfig],
) -> Result<String> {
    let mut properties: serde_json::Value = if properties.trim().is_empty() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        serde_json::from_str(properties)?
    };
    let Some(object) = properties.as_object_mut() else {
        bail!("table properties are not a JSON object")
    };
    let existing = parse_vector_index_columns(
        object
            .get(VECTOR_INDEX_COLUMNS_KEY)
            .and_then(serde_json::Value::as_str),
    )?;
    // A re-declaration from Spark/Flink/Python carries no PostgreSQL index
    // name; keep the name already assigned to the same column.
    let existing_names: HashMap<String, String> = existing
        .iter()
        .filter_map(|config| {
            config
                .name
                .clone()
                .map(|name| (config.column.clone(), name))
        })
        .collect();
    let replace: BTreeSet<&str> = configs
        .iter()
        .map(|config| config.column.as_str())
        .collect();
    let mut merged: Vec<VectorIndexTableConfig> = existing
        .into_iter()
        .filter(|config| !replace.contains(config.column.as_str()))
        .collect();
    merged.extend(configs.iter().cloned());
    for config in &mut merged {
        if config.name.is_none() {
            config.name = existing_names.get(&config.column).cloned();
        }
    }
    object.insert(
        VECTOR_INDEX_COLUMNS_KEY.to_string(),
        serde_json::Value::String(vector_index_columns_to_json(&merged)),
    );
    bump_epoch(object);
    object.insert(
        VECTOR_INDEX_AVAILABLE_KEY.to_string(),
        serde_json::Value::Bool(true),
    );
    Ok(serde_json::to_string(&properties)?)
}

fn properties_without_columns(
    properties: &str,
    columns: &BTreeSet<String>,
) -> Result<Option<(String, u64)>> {
    let mut properties: serde_json::Value = if properties.trim().is_empty() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        serde_json::from_str(properties)?
    };
    let Some(object) = properties.as_object_mut() else {
        bail!("table properties are not a JSON object")
    };
    let Some(raw) = object.get(VECTOR_INDEX_COLUMNS_KEY) else {
        return Ok(None);
    };
    let mut configs: Vec<serde_json::Value> = match raw {
        serde_json::Value::String(raw) => serde_json::from_str(raw)?,
        value => serde_json::from_value(value.clone())?,
    };
    let before = configs.len();
    configs.retain(|config| {
        !config
            .get("column")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|column| columns.contains(column))
    });
    if configs.len() == before {
        return Ok(None);
    }
    if configs.is_empty() {
        object.remove(VECTOR_INDEX_COLUMNS_KEY);
    } else {
        object.insert(
            VECTOR_INDEX_COLUMNS_KEY.to_string(),
            serde_json::Value::String(serde_json::to_string(&configs)?),
        );
    }
    let epoch = bump_epoch(object);
    Ok(Some((serde_json::to_string(&properties)?, epoch)))
}

async fn remove_declarations(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    columns: &BTreeSet<String>,
) -> Result<(bool, u64)> {
    let table_id = table_info.table_id.clone();
    let mut expected = table_info.properties.clone();
    for _ in 0..3 {
        let Some((properties, epoch)) = properties_without_columns(&expected, columns)?
        else {
            return Ok((false, vector_index_epoch(&expected)));
        };
        if client
            .update_table_properties_if_unchanged(&table_id, &expected, &properties)
            .await?
        {
            return Ok((true, epoch));
        }
        let Some(fresh) = client.get_table_info_by_table_id(&table_id).await? else {
            bail!("table '{table_id}' disappeared while dropping its vector index");
        };
        expected = fresh.properties;
    }
    bail!(
        "table '{table_id}' properties kept changing while dropping the \
         vector index; retry the drop"
    )
}

async fn bump_vector_index_epoch_and_state(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    available: Option<bool>,
) -> Result<u64> {
    let table_id = table_info.table_id.clone();
    let mut expected = table_info.properties.clone();
    for _ in 0..3 {
        let mut properties: serde_json::Value = if expected.trim().is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_str(&expected)?
        };
        let Some(object) = properties.as_object_mut() else {
            bail!("table properties are not a JSON object")
        };
        let epoch = bump_epoch(object);
        if let Some(available) = available {
            object.insert(
                VECTOR_INDEX_AVAILABLE_KEY.to_string(),
                serde_json::Value::Bool(available),
            );
        }
        let new_properties = serde_json::to_string(&properties)?;
        if client
            .update_table_properties_if_unchanged(&table_id, &expected, &new_properties)
            .await?
        {
            return Ok(epoch);
        }
        let Some(fresh) = client.get_table_info_by_table_id(&table_id).await? else {
            bail!("table '{table_id}' disappeared while bumping vector index epoch");
        };
        expected = fresh.properties;
    }
    bail!("table '{table_id}' properties kept changing while bumping vector epoch")
}

/// Re-declare a vector index after a drop that removed its declaration.
///
/// Writes the merged `vector_index_columns` property with CAS and clears the
/// drop tombstones for the declared columns.  The caller can then build or
/// rebuild the index.
pub async fn declare_vector_index(
    client: &lakesoul_metadata::MetaDataClient,
    table_name: &str,
    namespace: &str,
    configs: Vec<VectorIndexTableConfig>,
) -> Result<()> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    declare_vector_index_for_table(client, &table_info, configs).await
}

/// [`declare_vector_index`] for a table the caller already resolved.
///
/// `table_id` is unique across PostgreSQL schemas, so `public.t` and
/// `marts.t` cannot be confused even when both exist.
pub async fn declare_vector_index_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    configs: Vec<VectorIndexTableConfig>,
) -> Result<()> {
    if configs.is_empty() {
        bail!("at least one vector index config is required");
    }
    let table_id = table_info.table_id.clone();
    let namespace = table_info.table_namespace.clone();
    let table_name = table_info.table_name.clone();
    let mut table_info = table_info.clone();
    let mut declared = false;
    for _ in 0..3 {
        let properties =
            properties_with_vector_configs(&table_info.properties, &configs)?;
        if client
            .update_table_properties_if_unchanged(
                &table_id,
                &table_info.properties,
                &properties,
            )
            .await?
        {
            declared = true;
            break;
        }
        table_info = client
            .get_table_info_by_table_id(&table_id)
            .await?
            .ok_or_else(|| {
                report!("table '{table_id}' disappeared while declaring vector index")
            })?;
    }
    if !declared {
        bail!(
            "table '{table_id}' properties kept changing while declaring the \
             vector index; retry"
        );
    }
    crate::catalog::metadata_cache::invalidate_table(&namespace, &table_name);
    let catalog = client.vector_index_catalog();
    let columns: BTreeSet<&str> = configs
        .iter()
        .map(|config| config.column.as_str())
        .collect();
    let index_root = format!(
        "{}/_vector_index/",
        normalize_index_prefix(&table_info.table_path).trim_end_matches('/')
    );
    for prefix in catalog.list_dropped_under(&table_info.table_path).await? {
        let Some(rest) = prefix.strip_prefix(index_root.as_str()) else {
            continue;
        };
        let column = rest.split('/').next().unwrap_or_default();
        if columns.contains(column) {
            catalog.clear_dropped(&prefix).await?;
        }
    }
    Ok(())
}

/// Drop a vector index for a table.
///
/// This is the DataFusion/Rust entry point: it creates the object store from
/// the table path and the supplied object-store options, then performs the
/// drop.  The Python binding uses [`drop_vector_index_with_store`] because
/// its `store_config` is already parsed.
pub async fn drop_vector_index(
    client: &lakesoul_metadata::MetaDataClient,
    table_name: &str,
    namespace: &str,
    object_store_options: &HashMap<String, String>,
    options: DropVectorIndexOptions,
) -> Result<DropVectorIndexReport> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    drop_vector_index_for_table(client, &table_info, object_store_options, options).await
}

/// [`drop_vector_index`] for a table the caller already resolved.
pub async fn drop_vector_index_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    object_store_options: &HashMap<String, String>,
    options: DropVectorIndexOptions,
) -> Result<DropVectorIndexReport> {
    let Some(table_info) = client
        .get_table_info_by_table_id(&table_info.table_id)
        .await?
    else {
        bail!("table '{}' not found", table_info.table_id);
    };
    let mut store_options = object_store_options.clone();
    if (table_info.table_path.starts_with("s3://")
        || table_info.table_path.starts_with("s3a://"))
        && !store_options.contains_key("fs.s3a.bucket")
        && let Some(rest) = table_info
            .table_path
            .split_once("://")
            .map(|(_, rest)| rest)
        && let Some((bucket, _)) = rest.split_once('/')
    {
        store_options.insert("fs.s3a.bucket".to_string(), bucket.to_string());
    }
    let store = store_for_files(&table_info.table_path, &store_options)?;
    drop_vector_index_inner(client, store, table_info, options).await
}

/// Same as [`drop_vector_index`], with a caller-supplied object store.
pub async fn drop_vector_index_with_store(
    client: &lakesoul_metadata::MetaDataClient,
    store: Arc<dyn ObjectStore>,
    table_name: &str,
    namespace: &str,
    options: DropVectorIndexOptions,
) -> Result<DropVectorIndexReport> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    drop_vector_index_with_store_for_table(client, store, &table_info, options).await
}

/// [`drop_vector_index_with_store`] for a table the caller already resolved.
pub async fn drop_vector_index_with_store_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    store: Arc<dyn ObjectStore>,
    table_info: &TableInfo,
    options: DropVectorIndexOptions,
) -> Result<DropVectorIndexReport> {
    let Some(table_info) = client
        .get_table_info_by_table_id(&table_info.table_id)
        .await?
    else {
        bail!("table '{}' not found", table_info.table_id);
    };
    drop_vector_index_inner(client, store, table_info, options).await
}

async fn drop_vector_index_inner(
    client: &lakesoul_metadata::MetaDataClient,
    store: Arc<dyn ObjectStore>,
    table_info: TableInfo,
    options: DropVectorIndexOptions,
) -> Result<DropVectorIndexReport> {
    if options.partition_desc.is_some() && !options.keep_declaration {
        bail!(
            "partition-scoped drop requires keep_declaration=true: other              partitions still rely on the vector_index_columns declaration"
        );
    }

    let properties_json = if table_info.properties.trim().is_empty() {
        "{}"
    } else {
        table_info.properties.as_str()
    };
    let configs = parse_vector_index_from_table_properties(properties_json)?;
    let configured: BTreeSet<String> =
        configs.iter().map(|config| config.column.clone()).collect();
    let mut columns = target_columns(&configured, options.columns.clone())?;
    if let Some(requested) = options.columns.as_ref() {
        let missing: Vec<&String> = requested
            .iter()
            .filter(|column| !configured.contains(*column))
            .collect();
        if !missing.is_empty() {
            if !options.if_exists {
                bail!(
                    "column(s) {} are not vector-indexed",
                    missing
                        .iter()
                        .map(|column| format!("'{column}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            columns.retain(|column| configured.contains(column));
        }
    }
    let column_set: BTreeSet<String> = columns.iter().cloned().collect();

    let mut report = DropVectorIndexReport {
        table_name: table_info.table_name.clone(),
        namespace: table_info.table_namespace.clone(),
        columns: columns.clone(),
        epoch: vector_index_epoch(&table_info.properties),
        ..Default::default()
    };

    if columns.is_empty() {
        if options.if_exists {
            return Ok(report);
        }
        bail!("table has no vector_index_columns configured");
    }

    let table_prefix = normalize_index_prefix(&table_info.table_path);
    let table_prefix = table_prefix.trim_end_matches('/');
    const INDEX_MARKER: &str = "/_vector_index/";
    let catalog = client.vector_index_catalog();
    let mut shards: Vec<String> = Vec::new();
    let mut partitions = BTreeSet::new();
    for prefix in catalog.list_shards_under(&table_info.table_path).await? {
        // Unpartitioned tables store indexes at
        //   {table_path}/_vector_index/{column}/{partition}/{bucket}
        // while partitioned tables store them under each partition directory:
        //   {table_path}/dt=.../_vector_index/{column}/{partition}/{bucket}
        // Parse the marker instead of assuming the table root, and compare a
        // requested partition against the table directory (not the -5 index
        // partition that every data partition uses).
        let Some(marker) = prefix.find(INDEX_MARKER) else {
            continue;
        };
        let before_marker = &prefix[..marker];
        let Some(table_partition) = before_marker.strip_prefix(table_prefix) else {
            continue;
        };
        let table_partition = table_partition.trim_start_matches('/');

        let mut parts = prefix[marker + INDEX_MARKER.len()..].split('/');
        let column = parts.next().unwrap_or_default();
        if !column_set.contains(column) {
            continue;
        }
        let index_partition = parts.next().unwrap_or_default();
        let matches = match options.partition_desc.as_deref() {
            None => true,
            Some(wanted) if table_partition.is_empty() => index_partition == wanted,
            Some(wanted) => {
                table_partition == wanted || table_partition.replace('/', ",") == wanted
            }
        };
        if !matches {
            continue;
        }
        let partition = if table_partition.is_empty() {
            index_partition
        } else {
            table_partition
        };
        partitions.insert(partition.to_string());
        shards.push(prefix);
    }

    report.partitions = partitions.into_iter().collect::<Vec<_>>();
    report.shards_dropped = shards.len();
    report.dry_run = options.dry_run;
    if options.dry_run {
        return Ok(report);
    }

    let drop_id = Uuid::new_v4();
    report.drop_id = Some(drop_id.to_string());
    report.cleanup = "deferred".to_string();

    // Registry evidence for the dropped objects: the epoch being removed and
    // the table properties at drop time. Every shard prefix of this drop gets
    // one owner record so the tombstones are attributable.
    let dropped_epoch = vector_index_epoch(&table_info.properties);
    let dropped_properties: serde_json::Value =
        serde_json::from_str(properties_json).unwrap_or_else(|_| serde_json::json!({}));
    let dropped_owners: HashMap<String, VectorGcAdmissionOwner> = shards
        .iter()
        .map(|prefix| {
            (
                prefix.clone(),
                dropped_vector_owner(
                    &table_info,
                    &dropped_properties,
                    dropped_epoch,
                    prefix,
                ),
            )
        })
        .collect();

    // Phase 1a: install every tombstone before touching the declaration.
    // A concurrent build is blocked immediately, and a failed property
    // update can roll the tombstones back safely.
    for prefix in &shards {
        catalog
            .mark_dropped_for_job(prefix, "drop_vector_index", drop_id, "tombstoned")
            .await?;
    }

    // Phase 1b: update the declaration and bump the epoch.  The epoch is
    // part of the snapshot-cache key; the tombstone is the build guard.
    let declaration_result = if !options.keep_declaration {
        remove_declarations(client, &table_info, &column_set)
            .await
            .map(|(removed, epoch)| {
                report.declaration_removed = removed;
                report.epoch = epoch;
            })
    } else {
        bump_vector_index_epoch_and_state(client, &table_info, Some(false))
            .await
            .map(|epoch| report.epoch = epoch)
    };
    if let Err(error) = declaration_result {
        for prefix in &shards {
            let _ = catalog.clear_dropped(prefix).await;
        }
        return Err(error);
    }
    set_vector_index_available(
        &table_info.table_id,
        report.epoch,
        options.keep_declaration,
    );

    crate::catalog::metadata_cache::invalidate_table(
        &table_info.table_namespace,
        &table_info.table_name,
    );

    // Phase 1c: remove the control plane and process-local caches.
    for prefix in &shards {
        catalog.delete_shard(prefix).await?;
        let _ = catalog
            .set_drop_state(prefix, "control_plane_deleted")
            .await;
        lakesoul_io::index::cache::invalidate(IndexKind::Vector, prefix).await;
        lakesoul_io::vector::search::invalidate_lazy_shard(prefix);
        crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(
            prefix,
        );
    }

    // No shard means no object cleanup; still report the correct terminal
    // state instead of a misleading "deferred" job.
    if shards.is_empty() || !options.purge_files {
        report.cleanup = if options.keep_declaration {
            "completed".to_string()
        } else {
            "tombstone_retained".to_string()
        };
        return Ok(report);
    }

    // Phase 2: object cleanup.  Deferred mode returns immediately with a
    // persistent job id; a background task (or the GC API after a crash)
    // finishes the purge.
    if !options.wait_for_cleanup {
        for prefix in &shards {
            let _ = catalog.set_drop_state(prefix, "objects_pending").await;
        }
        spawn_drop_cleanup(
            Arc::clone(&store),
            catalog.clone(),
            shards.clone(),
            dropped_owners.clone(),
            options.grace,
            options.keep_declaration,
            drop_id,
        );
        return Ok(report);
    }

    if options.purge_files && !options.grace.is_zero() {
        tokio::time::sleep(options.grace).await;
    }
    let mut failures = Vec::new();
    for prefix in &shards {
        if options.purge_files {
            let owner = dropped_owners
                .get(prefix)
                .expect("every dropped shard prefix has an owner record");
            match cleanup_dropped_vector_prefix(&store, &catalog, prefix, owner).await {
                Ok((objects, bytes)) => {
                    report.objects_deleted =
                        report.objects_deleted.saturating_add(objects);
                    report.bytes_deleted = report.bytes_deleted.saturating_add(bytes);
                }
                Err(error) => {
                    failures.push(format!("{prefix}: {error}"));
                    let _ = catalog.set_drop_state(prefix, "objects_failed").await;
                    continue;
                }
            }
        }
        // When the declaration is removed the tombstone is the only guard
        // against a long-running writer that still carries the old table
        // property.  Keep it; an explicit rebuild clears it.  When the
        // declaration is kept, the user asked for a rebuildable index, so
        // release the prefix.
        if options.keep_declaration {
            catalog.clear_dropped(prefix).await?;
        } else {
            let _ = catalog.set_drop_state(prefix, "tombstone_retained").await;
        }
    }
    if !failures.is_empty() {
        bail!(
            "vector index control plane was removed but object cleanup failed \
             for: {}; rerun drop or use the drop-GC API",
            failures.join("; ")
        );
    }
    report.cleanup = if options.keep_declaration {
        "completed".to_string()
    } else {
        "tombstone_retained".to_string()
    };

    Ok(report)
}

/// Register the objects of a dropped vector prefix as GC-registry tombstones,
/// delete them under the drop tombstone, then acknowledge the deletion.
///
/// Registration happens before the object sweep: if the process crashes after
/// some deletions, the tombstones already fence those names and a retry (drop
/// again or the drop-GC API) only has to finish the sweep. Rows observed only
/// by the sweep are registered and acknowledged in the second metadata phase.
async fn cleanup_dropped_vector_prefix(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    prefix: &str,
    owner: &VectorGcAdmissionOwner,
) -> Result<(u64, u64)> {
    let listed = crate::index::gc::list_prefix_objects(store, prefix).await?;
    catalog
        .register_dropped_vector_objects(prefix, owner, &listed)
        .await?;
    let (objects, bytes, deleted) =
        crate::index::gc::delete_dropped_prefix_objects_tracked(store, catalog, prefix)
            .await?;
    catalog
        .finish_dropped_vector_objects(prefix, owner, &deleted)
        .await?;
    Ok((objects, bytes))
}

/// Registry owner evidence for one dropped shard prefix.
fn dropped_vector_owner(
    table_info: &TableInfo,
    properties: &serde_json::Value,
    index_epoch: u64,
    prefix: &str,
) -> VectorGcAdmissionOwner {
    let column = prefix
        .split_once("/_vector_index/")
        .and_then(|(_, rest)| rest.split('/').next())
        .unwrap_or_default()
        .to_owned();
    VectorGcAdmissionOwner {
        table_id: table_info.table_id.clone(),
        table_path: table_info.table_path.clone(),
        table_properties: properties.clone(),
        column,
        index_epoch,
    }
}

fn spawn_drop_cleanup(
    store: Arc<dyn ObjectStore>,
    catalog: VectorCatalog,
    prefixes: Vec<String>,
    owners: HashMap<String, VectorGcAdmissionOwner>,
    grace: Duration,
    keep_declaration: bool,
    drop_id: Uuid,
) {
    lakesoul_io::session::GLOBAL_RUNTIME.spawn(async move {
        if !grace.is_zero() {
            tokio::time::sleep(grace).await;
        }
        for prefix in prefixes {
            let Some(owner) = owners.get(&prefix) else {
                warn!(
                    drop_id = %drop_id,
                    prefix,
                    "deferred vector-index drop cleanup lost its registry owner; tombstone retained"
                );
                let _ = catalog.set_drop_state(&prefix, "objects_failed").await;
                continue;
            };
            match cleanup_dropped_vector_prefix(&store, &catalog, &prefix, owner).await {
                Ok(_) => {
                    if keep_declaration {
                        let _ = catalog.clear_dropped(&prefix).await;
                    } else {
                        let _ = catalog
                            .set_drop_state(&prefix, "tombstone_retained")
                            .await;
                    }
                }
                Err(error) => {
                    warn!(
                        drop_id = %drop_id,
                        prefix,
                        %error,
                        "deferred vector-index drop cleanup failed; tombstone retained for GC"
                    );
                    let _ = catalog.set_drop_state(&prefix, "objects_failed").await;
                }
            }
        }
    });
}

fn to_resolved_shard(
    prefix: &str,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> Result<ResolvedIndex> {
    let segments: Vec<SegmentEntry> = view
        .segments
        .iter()
        .map(|segment| SegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            segment_filename: segment.filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: segment.data_files.clone(),
            birth_version: segment.birth_version,
        })
        .collect();
    Ok(ResolvedIndex {
        kind: IndexKind::Vector,
        index_prefix: prefix.to_string(),
        commit_id: view.commit_id,
        generation: view.generation,
        version: view.version,
        header: view.header.clone(),
        segments: serde_json::to_value(&segments).map_err(|error| {
            report!("failed to serialize vector index segments: {}", error)
        })?,
        mutation_head: view.mutation_head.clone(),
        mutation_records: view.mutation_records,
    })
}

fn to_catalog_segments(
    segments: &[SegmentEntry],
    data_files: &[String],
) -> Vec<VectorSegmentEntry> {
    segments
        .iter()
        .map(|segment| VectorSegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            filename: segment.segment_filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: data_files.to_vec(),
            birth_version: segment.birth_version,
        })
        .collect()
}

async fn discard_unpublished_vector_segments(
    store: &Arc<dyn ObjectStore>,
    outcome: &ShardBuildOutcome,
    catalog: Option<&VectorCatalog>,
) {
    if outcome.new_segments.is_empty() {
        return;
    }
    // Unpublished build outputs are still vector index objects: deleting them
    // outside the GC registry would leave an unregistered deletion behind.
    // Without a provisioned registry keep them for a later registered sweep.
    if let Some(catalog) = catalog {
        match catalog.vector_gc_registry_ready().await {
            Ok(true) => {}
            Ok(false) => {
                warn!(
                    prefix = %outcome.index_prefix,
                    "vector GC registry is not provisioned; keeping unpublished segments instead of deleting them unregistered"
                );
                return;
            }
            Err(error) => {
                warn!(
                    prefix = %outcome.index_prefix,
                    %error,
                    "could not check the vector GC registry; keeping unpublished segments"
                );
                return;
            }
        }
    }
    let istore = IndexStore::new(store.clone(), outcome.index_prefix.clone());
    let mut removed: Vec<(String, u64)> = Vec::new();
    for segment in &outcome.new_segments {
        let object = istore.full_path(&segment.segment_filename);
        match store.delete(&object).await {
            Ok(()) => removed.push((segment.segment_filename.clone(), segment.file_size)),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => {
                warn!(%object, %error, "could not remove unpublished vector segment");
            }
        }
    }
    if let Some(catalog) = catalog
        && !removed.is_empty()
        && let Err(error) = catalog
            .record_deleted_vector_objects(&outcome.index_prefix, None, &removed)
            .await
    {
        warn!(
            prefix = %outcome.index_prefix,
            %error,
            "could not register discarded unpublished vector segments in the GC registry"
        );
    }
}

/// A lost base pin defers derived work, even when the build itself errored.
/// Let the build finish: cancelling it could strand object-store operations.
async fn await_auto_vector_build(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    check_base_pin: impl Fn() -> lakesoul_metadata::Result<()>,
    catalog: Option<&VectorCatalog>,
    build: impl Future<Output = std::result::Result<ShardBuildOutcome, RabitqError>>,
) -> Option<std::result::Result<ShardBuildOutcome, RabitqError>> {
    if let Err(error) = check_base_pin() {
        warn!(%prefix, %error, "deferring vector index build: base pin lost");
        return None;
    }
    let result = build.await;
    if let Err(error) = check_base_pin() {
        warn!(%prefix, %error, "deferring vector index build: base pin lost");
        if let Ok(outcome) = &result {
            discard_unpublished_vector_segments(store, outcome, catalog).await;
        }
        return None;
    }
    Some(result)
}

/// Build (or incrementally update, or rebuild) the vector index for newly
/// committed files of a write, then optionally garbage collect.
///
/// Files are grouped by `(partition_desc, hash_bucket_id)`; each group is
/// one index shard.  The current commit of every shard is resolved from the
/// catalog ([`VectorCatalog`]): without a commit the shard is built fresh,
/// with one the new vectors are appended as delta segments, and when any
/// cluster has drifted past `max_delta_ratio` the whole shard is rebuilt
/// from all of its active data files.
pub fn auto_build_vector_index<'a>(
    configs: &'a [VectorIndexTableConfig],
    primary_keys: &'a [String],
    object_store_options: &'a HashMap<String, String>,
    partition_files: &'a HashMap<String, (Vec<String>, u64)>,
    all_active_files: Option<&'a [String]>,
    catalog: &'a VectorCatalog,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> =
        Box::pin(auto_build_vector_index_impl(
            configs,
            primary_keys,
            object_store_options,
            partition_files,
            all_active_files,
            catalog,
        ));
    future
}

async fn auto_build_vector_index_impl(
    configs: &[VectorIndexTableConfig],
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
    partition_files: &HashMap<String, (Vec<String>, u64)>,
    all_active_files: Option<&[String]>,
    catalog: &VectorCatalog,
) -> Result<usize> {
    if configs.is_empty() || partition_files.is_empty() {
        return Ok(0);
    }
    if primary_keys.is_empty() {
        bail!("a vector index requires a table with a primary key");
    }
    let Some(first_file) = partition_files
        .values()
        .find_map(|(files, _)| files.first())
    else {
        return Ok(0);
    };
    let store = store_for_files(first_file, object_store_options)?;

    let mut built = 0usize;
    for config in configs {
        let vector_config = config.to_vector_index_config()?;
        let management = &config.management;
        let auto_rebuild = vector_config.rebuild_mode == "auto";
        // Files of each shard, for a full rebuild when drift is detected.
        let shard_all_files: HashMap<String, Vec<String>> = if auto_rebuild {
            match all_active_files {
                Some(all) => group_files_by_shard(all, IndexKind::Vector, &config.column),
                None => HashMap::new(),
            }
        } else {
            HashMap::new()
        };
        let mut failures: Vec<String> = Vec::new();
        for shard in group_shard_files(partition_files) {
            let (partition_desc, bucket, bucket_files) =
                (shard.partition_desc, shard.bucket, shard.files);
            let prefix =
                shard_index_prefix(&bucket_files, IndexKind::Vector, &config.column);
            let resolve_started = std::time::Instant::now();
            let resolved = match catalog.resolve(&prefix).await {
                Ok(view) => view,
                Err(error) => {
                    failures.push(format!(
                        "partition {partition_desc:?} bucket {bucket}: failed to resolve index: {error}"
                    ));
                    continue;
                }
            };
            let resolve_ms = resolve_started.elapsed().as_secs_f64() * 1000.0;
            let full_shard_files = shard_all_files.get(&prefix).cloned();
            // A failed delta can only be replaced when complete shard inputs
            // were explicitly captured; never replace from this write's suffix.
            let recovery_files = full_shard_files.clone();
            let should_rebuild = auto_rebuild
                && full_shard_files
                    .as_ref()
                    .is_some_and(|files| !files.is_empty())
                && resolved.as_ref().is_some_and(|view| {
                    let stats = view.cluster_stats();
                    rebuild_triggered(
                        &stats,
                        management.max_delta_ratio,
                        management.shard_max_delta_ratio,
                    )
                });
            let plan = plan_shard_build(
                resolved.as_ref(),
                should_rebuild,
                full_shard_files,
                bucket_files,
            );
            let mut builder = VectorShardIndexBuilder::new(
                store.clone(),
                vector_config.clone(),
                plan.files.clone(),
                primary_keys.to_vec(),
                object_store_options.clone().into(),
                None,
            )
            .with_index_prefix(prefix.clone());
            // The files this build reads, recorded on the new segments as
            // their coverage.
            let mut covered_files = plan.files.clone();
            let base_pin = if let Some(view) = &plan.base {
                let pins = [(prefix.clone(), view.commit_id)];
                let pin = match catalog
                    .acquire_pinned_read_views(&pins, "vector-auto-build")
                    .await
                {
                    Ok(pin) => pin,
                    Err(error) => {
                        warn!(%prefix, commit_id = view.commit_id, %error, "deferring vector index build: could not pin captured base");
                        continue;
                    }
                };
                builder = builder.with_base(to_resolved_shard(&prefix, view)?);
                Some(pin)
            } else {
                None
            };
            let check_base_pin = || match &base_pin {
                Some(pin) => pin.ensure_valid(),
                None => Ok(()),
            };
            let mut commit_mode = plan.mode;
            let build_started = std::time::Instant::now();
            let Some(result) = await_auto_vector_build(
                &store,
                &prefix,
                check_base_pin,
                Some(catalog),
                builder.build(),
            )
            .await
            else {
                continue;
            };
            let outcome = match result {
                Ok(outcome) => outcome,
                Err(error) if commit_mode == CommitMode::Delta => {
                    let Some(files) = recovery_files else {
                        failures.push(format!(
                            "partition {partition_desc:?} bucket {bucket}: delta failed ({error}); complete shard inputs are required for recovery"
                        ));
                        continue;
                    };
                    warn!(
                        "incremental vector index build for '{prefix}' failed ({error}); \
                         rebuilding from the captured complete shard file set"
                    );
                    commit_mode = CommitMode::Rebuild;
                    covered_files = files.clone();
                    let rebuild = VectorShardIndexBuilder::new(
                        store.clone(),
                        vector_config.clone(),
                        files,
                        primary_keys.to_vec(),
                        object_store_options.clone().into(),
                        None,
                    )
                    .with_index_prefix(prefix.clone())
                    .rebuild();
                    let Some(result) = await_auto_vector_build(
                        &store,
                        &prefix,
                        check_base_pin,
                        Some(catalog),
                        rebuild,
                    )
                    .await
                    else {
                        continue;
                    };
                    match result {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            failures.push(format!(
                                "partition {partition_desc:?} bucket {bucket}: {error}"
                            ));
                            continue;
                        }
                    }
                }
                Err(error) => {
                    failures.push(format!(
                        "partition {partition_desc:?} bucket {bucket}: {error}"
                    ));
                    continue;
                }
            };
            let build_ms = build_started.elapsed().as_secs_f64() * 1000.0;
            let commit_started = std::time::Instant::now();
            let commit_segments =
                to_catalog_segments(&outcome.new_segments, &covered_files);
            if let Err(error) = check_base_pin() {
                warn!(%prefix, %error, "deferring vector index publication: base pin lost");
                discard_unpublished_vector_segments(&store, &outcome, Some(catalog))
                    .await;
                continue;
            }
            // Hold the pin through mutation sidecar preparation and catalog CAS.
            // Always observe the publication result, even if the pin is lost.
            match commit_vector_build(
                &store,
                catalog,
                &prefix,
                &outcome.header,
                commit_segments,
                outcome.upserted_keys,
                commit_mode,
                resolved.as_ref(),
            )
            .await
            {
                Ok(Some(_)) => {}
                Ok(None) => continue,
                Err(error) => {
                    if let Err(pin_error) = check_base_pin() {
                        warn!(%prefix, %pin_error, %error, "deferring vector index after a publication error with a lost base pin; retaining build artifacts");
                        continue;
                    }
                    failures.push(format!(
                        "partition {partition_desc:?} bucket {bucket}: {error}"
                    ));
                    continue;
                }
            }
            let commit_ms = commit_started.elapsed().as_secs_f64() * 1000.0;
            // A confirmed commit remains a success if the pin expired in flight.
            // Release before this writer's optional GC to avoid retaining the base.
            if let Some(pin) = base_pin
                && let Err(error) = pin.release().await
            {
                warn!(%prefix, %error, "could not release vector writer base pin");
            }
            built += 1;
            let gc_ms = 0.0;
            // Vector object deletion must go through the registry-backed
            // retirement protocol. The write path never performs physical vector
            // GC; the unified `lakesoul index_maintenance` worker reclaims
            // retired objects automatically.
            let _ = management.gc_enabled;
            debug!(
                prefix = %prefix,
                rebuilt = should_rebuild,
                resolve_ms,
                build_ms,
                commit_ms,
                gc_ms,
                "vector index shard updated"
            );
        }
        if !failures.is_empty() {
            return Err(report!(
                "vector index build failed for column '{}': {}",
                config.column,
                failures.join("; ")
            ));
        }
    }
    Ok(built)
}

/// Rebuild every vector index shard of a table from scratch (fresh
/// k-means over all of the table's active data files), regardless of the
/// configured `rebuild_mode`/`max_delta_ratio`.
///
/// Returns the number of rebuilt shards.  Fails loudly when any shard of a
/// configured column fails.
pub fn rebuild_vector_index<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_name: &'a str,
    namespace: &'a str,
    primary_keys: &'a [String],
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(async move {
        let Some(table_info) = client
            .get_table_info_by_table_name(table_name, namespace)
            .await?
        else {
            bail!("table '{namespace}.{table_name}' not found");
        };
        rebuild_vector_index_for_table(
            client,
            &table_info,
            primary_keys,
            object_store_options,
        )
        .await
    });
    future
}

/// [`rebuild_vector_index`] for a table the caller already resolved.
pub fn rebuild_vector_index_for_table<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    primary_keys: &'a [String],
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    rebuild_vector_index_columns_for_table(
        client,
        table_info,
        primary_keys,
        None,
        object_store_options,
    )
}

/// Rebuild only the vector indexes on `columns` (`None` means every declared
/// column).  `REINDEX INDEX` uses this to leave the table's other vector
/// indexes untouched.
pub fn rebuild_vector_index_columns_for_table<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    primary_keys: &'a [String],
    columns: Option<Vec<String>>,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> =
        Box::pin(rebuild_vector_index_for_table_impl(
            client,
            table_info.table_id.clone(),
            primary_keys,
            columns.map(|columns| columns.into_iter().collect()),
            object_store_options,
        ));
    future
}

async fn rebuild_vector_index_for_table_impl(
    client: &lakesoul_metadata::MetaDataClient,
    table_id: String,
    primary_keys: &[String],
    columns: Option<BTreeSet<String>>,
    object_store_options: SecretMap,
) -> Result<usize> {
    let Some(table_info) = client.get_table_info_by_table_id(&table_id).await? else {
        bail!("table '{table_id}' not found");
    };
    let properties_json = if table_info.properties.trim().is_empty() {
        "{}"
    } else {
        table_info.properties.as_str()
    };
    let configs = parse_vector_index_from_table_properties(properties_json)?
        .into_iter()
        .filter(|config| {
            columns
                .as_ref()
                .is_none_or(|columns| columns.contains(&config.column))
        })
        .collect::<Vec<_>>();
    if configs.is_empty() {
        return Ok(0);
    }
    // A rebuild changes the index generation; bump the epoch so snapshot
    // caches keyed by the table epoch cannot serve the old generation.
    let availability_epoch =
        bump_vector_index_epoch_and_state(client, &table_info, Some(true)).await?;
    set_vector_index_available(&table_info.table_id, availability_epoch, true);
    if primary_keys.is_empty() {
        bail!("a vector index requires a table with a primary key");
    }
    let all_active_files = client
        .get_data_files_by_table_id(&table_info.table_id)
        .await?;
    let Some(first_file) = all_active_files.first() else {
        return Ok(0);
    };
    let store = store_for_files(first_file, &object_store_options)?;
    let catalog = client.vector_index_catalog();
    // Rebuild publications carry the same verified source proof as worker
    // catch-up; otherwise a table rebuilt through this API cannot later use
    // repack/GC or derived layout maintenance.
    let snapshot = client
        .vector_batch_metadata(&table_id)
        .await?
        .ok_or_else(|| report!("vector rebuild metadata snapshot disappeared"))?;
    let table_info = &snapshot.table_info;
    let properties: serde_json::Value =
        serde_json::from_str(if table_info.properties.trim().is_empty() {
            "{}"
        } else {
            &table_info.properties
        })?;
    let index_epoch = crate::vector_maintenance::source_index_epoch(&properties)?;
    let schema_identity = if table_info.table_schema_arrow_ipc_json_hash.is_empty() {
        serde_json::to_string(&serde_json::from_str::<serde_json::Value>(
            &table_info.table_schema,
        )?)?
    } else {
        table_info.table_schema_arrow_ipc_json_hash.clone()
    };

    let mut rebuilt = 0usize;
    let mut failures: Vec<String> = Vec::new();
    for config in &configs {
        let vector_config = config.to_vector_index_config()?;
        let mut capture_by_prefix: HashMap<String, (String, u32, Vec<String>)> =
            HashMap::new();
        for file in &snapshot.data_files {
            let canonical = canonical_source_path(&file.path)?;
            let bucket_id = source_file_bucket(&canonical)?;
            let prefix = canonical_index_prefix(
                &table_info.table_path,
                &file.partition_desc,
                bucket_id,
                IndexKind::Vector,
                &config.column,
            )?;
            capture_by_prefix
                .entry(prefix)
                .or_insert_with(|| (file.partition_desc.clone(), bucket_id, Vec::new()))
                .2
                .push(canonical);
        }
        // Group every active file into its shard.
        let mut shards: Vec<(String, Vec<String>)> =
            group_files_by_shard(&all_active_files, IndexKind::Vector, &config.column)
                .into_iter()
                .collect();
        shards.sort_by(|a, b| a.0.cmp(&b.0));
        for (prefix, files) in shards {
            // An explicit rebuild claims the shard: clear a pending drop
            // tombstone before publishing a new generation.
            catalog.clear_dropped(&prefix).await?;
            // Capture the publication expectation before reading any source
            // rows. A newer delta must make this whole replacement retry.
            let build_base = catalog.resolve(&prefix).await?;
            let covered_files = files.clone();
            let cdc_column = crate::vector_maintenance::table_cdc_column(&properties);
            let mut builder = VectorShardIndexBuilder::new(
                store.clone(),
                vector_config.clone(),
                files,
                primary_keys.to_vec(),
                object_store_options.clone(),
                None,
            )
            .with_index_prefix(prefix.clone());
            if let Some(cdc_column) = &cdc_column {
                // Explicit rebuilds use the complete MOR/CDC-visible snapshot,
                // matching the verified worker retrain path.
                builder = builder.with_cdc_column(cdc_column.clone(), true);
            }
            let result = builder.rebuild().await;
            match result {
                Ok(outcome) => {
                    let commit_segments =
                        to_catalog_segments(&outcome.new_segments, &covered_files);
                    let commit_result = match capture_by_prefix.get(&prefix) {
                        Some((partition_desc, bucket_id, canonical_files)) => {
                            match IndexSourceSnapshot::capture(
                                &snapshot,
                                canonical_files,
                                IndexSourceCapture {
                                    partition_desc: partition_desc.clone(),
                                    column: config.column.clone(),
                                    bucket_id: *bucket_id,
                                    index_epoch,
                                    schema_identity: schema_identity.clone(),
                                    codebook_id: Uuid::new_v4().to_string(),
                                    visibility_complete: true,
                                },
                            ) {
                                Ok(proof) => {
                                    commit_vector_build_with_source(
                                        &store,
                                        &catalog,
                                        &prefix,
                                        &outcome.header,
                                        commit_segments,
                                        Vec::new(),
                                        CommitMode::Rebuild,
                                        build_base.as_ref(),
                                        &proof,
                                    )
                                    .await
                                }
                                Err(error) => Err(error.into()),
                            }
                        }
                        None => {
                            commit_vector_build(
                                &store,
                                &catalog,
                                &prefix,
                                &outcome.header,
                                commit_segments,
                                Vec::new(),
                                CommitMode::Rebuild,
                                build_base.as_ref(),
                            )
                            .await
                        }
                    };
                    match commit_result {
                        Ok(Some(_)) => {
                            crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(&prefix);
                            rebuilt += 1;
                        }
                        Ok(None) => {}
                        Err(error) => failures.push(format!("{prefix}: {error}")),
                    }
                }
                Err(error) => failures.push(format!("{prefix}: {error}")),
            }
        }
    }
    // The epoch was already advanced (and the availability flag published)
    // before this rebuild started.  Bumping it again here would change the
    // table guard after the source proofs were captured, so every verified
    // proof would look stale to the planner and single-query vector searches
    // would fall back to an exact full scan.  Only make the final visibility
    // durable; the earlier bump owns cache invalidation.
    if rebuilt > 0 {
        set_vector_index_available(
            &table_info.table_id,
            vector_index_epoch(&table_info.properties),
            true,
        );
        crate::catalog::metadata_cache::invalidate_table(
            &table_info.table_namespace,
            &table_info.table_name,
        );
    }
    if !failures.is_empty() {
        return Err(report!(
            "vector index rebuild failed for column(s): {}",
            failures.join("; ")
        ));
    }
    Ok(rebuilt)
}

/// Publish whether a declared vector index is usable.
///
/// A deferred declaration starts with `vector_index_available = false`; the
/// background runner flips it to `true` after building the pending shards.
/// Keeping the property accurate lets the planner fall back to an exact,
/// correctly ordered scan instead of requesting index-only ordering from an
/// index that does not exist yet.
pub async fn mark_vector_index_available(
    client: &lakesoul_metadata::MetaDataClient,
    table_name: &str,
    namespace: &str,
    available: bool,
) -> Result<()> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    mark_vector_index_available_for_table(client, &table_info, available).await
}

/// [`mark_vector_index_available`] for a table the caller already resolved.
pub async fn mark_vector_index_available_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    available: bool,
) -> Result<()> {
    let Some(table_info) = client
        .get_table_info_by_table_id(&table_info.table_id)
        .await?
    else {
        bail!("table '{}' not found", table_info.table_id);
    };
    // The in-process state is not enough: the planner reads the persisted
    // table property in every process. Persist whenever the flag is missing
    // (a table created through a path that did not write it) instead of
    // short-circuiting on the default value.
    let flag_present = serde_json::from_str::<serde_json::Value>(&table_info.properties)
        .ok()
        .and_then(|value| value.get(VECTOR_INDEX_AVAILABLE_KEY).cloned())
        .is_some();
    if flag_present && vector_index_available(&table_info.properties) == available {
        set_vector_index_available(
            &table_info.table_id,
            vector_index_epoch(&table_info.properties),
            available,
        );
        return Ok(());
    }
    let availability_epoch =
        bump_vector_index_epoch_and_state(client, &table_info, Some(available)).await?;
    set_vector_index_available(&table_info.table_id, availability_epoch, available);
    crate::catalog::metadata_cache::invalidate_table(
        &table_info.table_namespace,
        &table_info.table_name,
    );
    Ok(())
}

/// What a tombstone object sweep did.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct DropGcReport {
    pub table_name: String,
    pub namespace: String,
    pub tombstones: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
}

/// Sweep objects left behind by a failed or deferred vector-index drop.
///
/// Every swept object is registered in the vector GC registry before deletion
/// and acknowledged afterwards, like the inline drop path. Tombstones are
/// deliberately retained: they prevent a stale writer from recreating a
/// dropped index. An explicit rebuild claims and clears them.
pub async fn gc_dropped_vector_index_objects(
    client: &lakesoul_metadata::MetaDataClient,
    table_name: &str,
    namespace: &str,
    object_store_options: &HashMap<String, String>,
) -> Result<DropGcReport> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    let mut store_options = object_store_options.clone();
    if (table_info.table_path.starts_with("s3://")
        || table_info.table_path.starts_with("s3a://"))
        && !store_options.contains_key("fs.s3a.bucket")
        && let Some(rest) = table_info
            .table_path
            .split_once("://")
            .map(|(_, rest)| rest)
        && let Some((bucket, _)) = rest.split_once('/')
    {
        store_options.insert("fs.s3a.bucket".to_string(), bucket.to_string());
    }
    let store = store_for_files(&table_info.table_path, &store_options)?;
    let catalog = client.vector_index_catalog();
    let prefixes = catalog.list_dropped_under(&table_info.table_path).await?;
    let properties_json = if table_info.properties.trim().is_empty() {
        "{}"
    } else {
        table_info.properties.as_str()
    };
    let properties: serde_json::Value =
        serde_json::from_str(properties_json).unwrap_or_else(|_| serde_json::json!({}));
    let epoch = vector_index_epoch(&table_info.properties);
    let mut report = DropGcReport {
        table_name: table_info.table_name.clone(),
        namespace: table_info.table_namespace.clone(),
        tombstones: prefixes.len(),
        ..Default::default()
    };
    for prefix in prefixes {
        let owner = dropped_vector_owner(&table_info, &properties, epoch, &prefix);
        let (objects, bytes) =
            cleanup_dropped_vector_prefix(&store, &catalog, &prefix, &owner).await?;
        report.objects_deleted = report.objects_deleted.saturating_add(objects);
        report.bytes_deleted = report.bytes_deleted.saturating_add(bytes);
        // Terminal for the drop state machine; the tombstone remains the
        // stale-writer guard until an explicit rebuild/declare clears it.
        let _ = catalog.set_drop_state(&prefix, "tombstone_retained").await;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::index::config::IndexManagementConfig;

    #[test]
    fn availability_flag_controls_pushdown_default() {
        // Inline-declared tables predate the flag: an index exists, so keep
        // the historical "available" default.
        assert!(vector_index_available("{}"));
        assert!(vector_index_available(r#"{"vector_index_columns":"[]"}"#));
        assert!(vector_index_available(r#"{"vector_index_available":true}"#));
        assert!(!vector_index_available(
            r#"{"vector_index_available":false}"#
        ));
        // A deferred declaration without a persisted flag was never built by a
        // writer; planning a vector-index fast path on it would read shards that
        // do not exist.
        assert!(!vector_index_available(
            r#"{"vector_index_maintenance":"deferred"}"#
        ));
        assert!(!vector_index_available(
            r#"{"index_maintenance":"deferred"}"#
        ));
        assert!(!vector_index_available(r#"{"index_maintenance":"off"}"#));
        // The explicit flag wins over the maintenance mode.
        assert!(vector_index_available(
            r#"{"vector_index_available":true,"vector_index_maintenance":"deferred"}"#
        ));
        assert!(!vector_index_available(
            r#"{"vector_index_available":false}"#
        ));
    }

    #[test]
    fn stale_provider_snapshot_cannot_demote_published_availability() {
        let table = format!("table_availability_{}", uuid::Uuid::new_v4().simple());
        // The first worker build publishes the flag (epoch 1). A provider built
        // from the pre-build `LakeSoulTable` snapshot still carries the
        // deferred declaration (epoch 0) and must not send the planner back to
        // the legacy scan: writes build throw-away providers from stale
        // metadata and would otherwise poison every later query in the process.
        set_vector_index_available(&table, 1, true);
        observe_vector_index_available(
            &table,
            r#"{"vector_index_columns":"[{\"column\":\"vec\"}]","vector_index_available":false,"vector_index_maintenance":"deferred"}"#,
        );
        assert!(!is_vector_index_unavailable(&table));
        // A newer transition still wins: dropping the declaration with
        // `keep_declaration=true` bumps the epoch and makes it unavailable.
        set_vector_index_available(&table, 2, false);
        assert!(is_vector_index_unavailable(&table));
        // An observation at a newer epoch is applied; a stale one is not.
        observe_vector_index_available(
            &table,
            r#"{"vector_index_columns":"[{\"column\":\"vec\"}]","vector_index_available":true,"vector_index_epoch":3}"#,
        );
        assert!(!is_vector_index_unavailable(&table));
        observe_vector_index_available(
            &table,
            r#"{"vector_index_columns":"[{\"column\":\"vec\"}]","vector_index_available":false,"vector_index_epoch":1}"#,
        );
        assert!(!is_vector_index_unavailable(&table));
        // A table without a vector declaration never needs a cached entry; a
        // stale snapshot may not erase a newer drop tombstone either.
        let no_index = format!("table_availability_{}", uuid::Uuid::new_v4().simple());
        set_vector_index_available(&no_index, 4, false);
        observe_vector_index_available(&no_index, r#"{"vector_index_epoch":2}"#);
        assert!(is_vector_index_unavailable(&no_index));
        observe_vector_index_available(&no_index, r#"{"vector_index_epoch":5}"#);
        assert!(!is_vector_index_unavailable(&no_index));
    }

    #[tokio::test]
    async fn auto_vector_build_defers_a_dropped_legacy_base_before_source_io() {
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let catalog = client.primary_only().await.vector_index_catalog();
        let root = tempfile::tempdir().unwrap();
        let files = vec![
            root.path()
                .join("part-absent_0.vortex")
                .to_str()
                .unwrap()
                .to_owned(),
        ];
        let prefix = shard_index_prefix(&files, IndexKind::Vector, "vec");
        let base = catalog
            .commit(
                &prefix,
                b"legacy header",
                &[VectorSegmentEntry {
                    cluster_id: 0,
                    segment_version: 0,
                    filename: "base.seg".into(),
                    num_vectors: 1,
                    file_size: 1,
                    data_files: Vec::new(),
                    birth_version: 1,
                }],
                CommitMode::Rebuild,
            )
            .await
            .unwrap();
        // Resolve can still see this commit, but exact pin acquisition rejects it.
        catalog
            .mark_dropped(&prefix, "writer pin test")
            .await
            .unwrap();
        assert_eq!(
            catalog.resolve(&prefix).await.unwrap().unwrap().commit_id,
            base.commit_id
        );
        let built = auto_build_vector_index(
            &[config("auto", 1.0)],
            &["id".into()],
            &HashMap::new(),
            &HashMap::from([("-5".into(), (files.clone(), 1))]),
            Some(&files),
            &catalog,
        )
        .await
        .expect("a stale derived shard does not fail a data write");
        assert_eq!(built, 0);
        assert_eq!(
            catalog.resolve(&prefix).await.unwrap().unwrap().commit_id,
            base.commit_id
        );
        assert!(!catalog.has_live_read_leases(&prefix).await.unwrap());
        catalog.delete_shard(&prefix).await.unwrap();
        catalog.clear_dropped(&prefix).await.unwrap();
    }

    fn test_pin(valid: bool) -> lakesoul_metadata::Result<()> {
        if valid {
            Ok(())
        } else {
            Err(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(
                "test pin lost".into(),
            ))
        }
    }

    #[tokio::test]
    async fn auto_vector_build_does_not_poll_work_with_an_invalid_pin() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let result =
            await_auto_vector_build(&store, "vector", || test_pin(false), None, async {
                panic!("invalid pin must prevent base IO")
            })
            .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn auto_vector_build_finishes_before_discarding_only_unpublished_outputs() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let istore = IndexStore::new(store.clone(), "vector".into());
        let base = istore.full_path("base.seg");
        let native = object_store::path::Path::from("source.vortex");
        let unpublished = istore.full_path("new.seg");
        for object in [&base, &native] {
            store
                .put(object, bytes::Bytes::from_static(b"retained").into())
                .await
                .unwrap();
        }
        let valid = std::cell::Cell::new(true);
        let finished = std::cell::Cell::new(false);
        let result = await_auto_vector_build(
            &store,
            "vector",
            || test_pin(valid.get()),
            None,
            async {
                valid.set(false);
                tokio::task::yield_now().await;
                // The builder must finish this write before the caller can discard it.
                store
                    .put(&unpublished, bytes::Bytes::from_static(b"new").into())
                    .await
                    .unwrap();
                finished.set(true);
                Ok(ShardBuildOutcome {
                    index_prefix: "vector".into(),
                    header: Vec::new(),
                    new_segments: vec![SegmentEntry {
                        cluster_id: 0,
                        segment_version: 1,
                        segment_filename: "new.seg".into(),
                        num_vectors: 1,
                        file_size: 3,
                        data_files: vec!["source.vortex".into()],
                        birth_version: 0,
                    }],
                    upserted_keys: Vec::new(),
                })
            },
        )
        .await;
        assert!(result.is_none());
        assert!(
            finished.get(),
            "lost pin must not cancel an in-flight build"
        );
        assert!(store.head(&unpublished).await.is_err());
        assert!(store.head(&base).await.is_ok());
        assert!(store.head(&native).await.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn discard_unpublished_segments_registers_registry_tombstones() {
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let catalog = client.vector_index_catalog();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let prefix = format!("discard-unpublished-{}", uuid::Uuid::new_v4().simple());
        let filename = "_builds/stage/pack_discard.seg";
        let object = IndexStore::new(store.clone(), prefix.clone()).full_path(filename);
        store
            .put(&object, bytes::Bytes::from_static(b"seg").into())
            .await
            .unwrap();
        let outcome = ShardBuildOutcome {
            index_prefix: prefix.clone(),
            header: Vec::new(),
            new_segments: vec![SegmentEntry {
                cluster_id: 0,
                segment_version: 0,
                segment_filename: filename.into(),
                num_vectors: 1,
                file_size: 3,
                data_files: vec![],
                birth_version: 0,
            }],
            upserted_keys: Vec::new(),
        };
        discard_unpublished_vector_segments(&store, &outcome, Some(&catalog)).await;
        assert!(
            store.head(&object).await.is_err(),
            "the unpublished staged output must be removed"
        );
        let pool = client.pooled_client().lock().await.clone();
        let name = filename.to_owned();
        let row = pool
            .query_opt(
                "select retired_at is not null, deleted_at is not null \
                 from public.vector_gc_object_registry \
                 where index_prefix=$1 and filename=$2",
                lakesoul_metadata::QueryType::RW,
                &[&prefix, &name],
            )
            .await
            .unwrap()
            .expect("discarded staged object must be registered");
        assert!(row.get::<_, bool>(0), "staged tombstone must be retired");
        assert!(
            row.get::<_, bool>(1),
            "staged tombstone must be acknowledged"
        );
    }

    #[tokio::test]
    async fn auto_vector_build_defers_only_build_errors_with_a_lost_pin() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for lost in [false, true] {
            let valid = std::cell::Cell::new(true);
            let result = await_auto_vector_build(
                &store,
                "vector",
                || test_pin(valid.get()),
                None,
                async {
                    valid.set(!lost);
                    tokio::task::yield_now().await;
                    Err(RabitqError::Io("build failed".into()))
                },
            )
            .await;
            if lost {
                assert!(
                    result.is_none(),
                    "pin loss forbids recovery from the old shard plan"
                );
            } else {
                assert!(
                    matches!(result, Some(Err(RabitqError::Io(message))) if message == "build failed")
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_lease_drop_defers_physical_objects_until_release() {
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let catalog = client.vector_index_catalog();
        let prefix = format!("read-lease-drop-{}", Uuid::new_v4());
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let object =
            object_store::path::Path::from(format!("{prefix}/cluster_0000_v0000.seg"));
        store
            .put(&object, bytes::Bytes::from_static(b"old").into())
            .await
            .unwrap();
        let segment = VectorSegmentEntry {
            cluster_id: 0,
            segment_version: 0,
            filename: "cluster_0000_v0000.seg".into(),
            num_vectors: 1,
            file_size: 3,
            data_files: Vec::new(),
            birth_version: 0,
        };
        let view = catalog
            .commit(&prefix, b"header", &[segment], CommitMode::Rebuild)
            .await
            .unwrap();
        let lease = catalog
            .acquire_pinned_read_views(
                &[(prefix.clone(), view.commit_id)],
                "drop-object-test",
            )
            .await
            .unwrap();
        catalog.mark_dropped(&prefix, "test").await.unwrap();
        catalog.delete_shard(&prefix).await.unwrap();
        let cleanup_store = store.clone();
        let cleanup_catalog = catalog.clone();
        let cleanup_prefix = prefix.clone();
        let mut cleanup = tokio::spawn(async move {
            crate::index::gc::delete_dropped_prefix_objects(
                &cleanup_store,
                &cleanup_catalog,
                &cleanup_prefix,
            )
            .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut cleanup)
                .await
                .is_err()
        );
        assert!(store.get(&object).await.is_ok());
        lease.release().await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(2), cleanup)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(report, (1, 3));
        assert!(store.get(&object).await.is_err());
        catalog.clear_dropped(&prefix).await.unwrap();
    }

    fn schema() -> arrow::datatypes::Schema {
        use arrow::datatypes::{DataType, Field};
        arrow::datatypes::Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    8,
                ),
                false,
            ),
        ])
    }

    fn config(rebuild_mode: &str, max_delta_ratio: f32) -> VectorIndexTableConfig {
        VectorIndexTableConfig {
            column: "vec".to_string(),
            name: None,
            params: VectorIndexParams {
                dim: 8,
                nlist: 4,
                sample_per_centroid: 64,
                total_bits: 7,
                metric: "L2".to_string(),
                rotator_type: "FhtKac".to_string(),
                seed: 42,
                use_faster_config: true,
            },
            management: IndexManagementConfig {
                rebuild_mode: rebuild_mode.to_string(),
                max_delta_ratio,
                ..Default::default()
            },
        }
    }

    #[test]
    fn redeclaring_keeps_the_postgres_index_name() {
        let properties = r#"{"vector_index_columns":"[{\"column\":\"vec\",\"dim\":8,\"name\":\"docs_vec_idx\"}]"}"#;
        let mut config = config("auto", 1.0);
        config.name = None;
        let updated = properties_with_vector_configs(properties, &[config]).unwrap();
        assert!(
            updated.contains("docs_vec_idx"),
            "the name must survive a re-declaration: {updated}"
        );
    }

    #[test]
    fn parse_and_validate_rebuild_options() {
        let configs =
            parse_vector_index_columns(Some(r#"[{"column":"vec","dim":8}]"#)).unwrap();
        assert_eq!(
            configs[0].management.rebuild_mode, "auto",
            "default is auto"
        );
        assert_eq!(configs[0].management.max_delta_ratio, 1.0);
        assert_eq!(configs[0].params.sample_per_centroid, 64);

        let configs = parse_vector_index_columns(Some(
            r#"[{"column":"vec","dim":8,"rebuild_mode":"none","max_delta_ratio":0.25,"sample_per_centroid":256}]"#,
        ))
        .unwrap();
        assert_eq!(configs[0].management.rebuild_mode, "none");
        assert_eq!(configs[0].management.max_delta_ratio, 0.25);
        assert_eq!(configs[0].params.sample_per_centroid, 256);
        let native = configs[0].to_vector_index_config().unwrap();
        assert_eq!(native.sample_per_centroid, 256);
        let serialized = vector_index_columns_to_json(&configs);
        assert!(
            serialized.contains("\"sample_per_centroid\":256"),
            "{serialized}"
        );
        validate_vector_index_configs(&configs, &schema(), &["id".to_string()]).unwrap();
    }

    #[test]
    fn shard_level_delta_ratio_triggers_uniform_drift_rebuild() {
        use lakesoul_metadata::index_catalog::ClusterIndexStat;
        let stats: Vec<ClusterIndexStat> = (0..4)
            .map(|cluster_id| ClusterIndexStat {
                cluster_id,
                base_vectors: 2500,
                delta_vectors: 300,
            })
            .collect();
        // Per-cluster ratios stay below 1.0, but 1200/10000 = 0.12 exceeds the
        // shard-level 0.1 trigger, so uniform drift still schedules a rebuild.
        assert!(!stats.iter().any(|c| c.delta_ratio() > 1.0));
        assert!(rebuild_triggered(&stats, 1.0, 0.1));
        assert!(!rebuild_triggered(&stats, 1.0, 0.2));
        // Disabled shard trigger and no per-cluster drift means no rebuild.
        let fresh: Vec<ClusterIndexStat> = (0..4)
            .map(|cluster_id| ClusterIndexStat {
                cluster_id,
                base_vectors: 2500,
                delta_vectors: 0,
            })
            .collect();
        assert!(!rebuild_triggered(&fresh, 1.0, 0.0));
        // One hot cluster is still caught by the per-cluster term.
        let hot = vec![
            ClusterIndexStat {
                cluster_id: 0,
                base_vectors: 100,
                delta_vectors: 500,
            },
            ClusterIndexStat {
                cluster_id: 1,
                base_vectors: 5000,
                delta_vectors: 0,
            },
        ];
        assert!(rebuild_triggered(&hot, 1.0, 0.0));
    }

    #[test]
    fn validate_rejects_bad_rebuild_options() {
        let err = validate_vector_index_configs(
            &[config("sometimes", 1.0)],
            &schema(),
            &["id".to_string()],
        )
        .unwrap_err();
        assert!(err.to_string().contains("rebuild_mode"), "{err}");

        let err = validate_vector_index_configs(
            &[config("auto", 0.0)],
            &schema(),
            &["id".to_string()],
        )
        .unwrap_err();
        assert!(err.to_string().contains("max_delta_ratio"), "{err}");
    }

    #[test]
    fn validate_rejects_bad_sample_per_centroid() {
        for bad in [0, 4097] {
            let mut cfg = config("auto", 1.0);
            cfg.params.sample_per_centroid = bad;
            let err =
                validate_vector_index_configs(&[cfg], &schema(), &["id".to_string()])
                    .unwrap_err();
            assert!(err.to_string().contains("sample_per_centroid"), "{err}");
        }
    }

    #[test]
    fn validate_accepts_float16_vector_columns() {
        use arrow::datatypes::{DataType, Field};
        for element in [DataType::Float16, DataType::Float32, DataType::Float64] {
            let fixed = arrow::datatypes::Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new(
                    "vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", element.clone(), true)),
                        8,
                    ),
                    false,
                ),
            ]);
            validate_vector_index_configs(
                &[config("auto", 1.0)],
                &fixed,
                &["id".to_string()],
            )
            .unwrap_or_else(|e| panic!("FixedSizeList<{element}>: {e}"));

            // The SQL scenario's variable-length `List` column shape.
            let list = arrow::datatypes::Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new(
                    "vec",
                    DataType::List(Arc::new(Field::new("item", element.clone(), true))),
                    false,
                ),
            ]);
            validate_vector_index_configs(
                &[config("auto", 1.0)],
                &list,
                &["id".to_string()],
            )
            .unwrap_or_else(|e| panic!("List<{element}>: {e}"));
        }

        let boolean = arrow::datatypes::Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new(
                "vec",
                DataType::List(Arc::new(Field::new("item", DataType::Boolean, true))),
                false,
            ),
        ]);
        let err = validate_vector_index_configs(
            &[config("auto", 1.0)],
            &boolean,
            &["id".to_string()],
        )
        .unwrap_err();
        assert!(err.to_string().contains("Float16/Float32/Float64"), "{err}");
    }
}
