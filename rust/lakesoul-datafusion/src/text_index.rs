// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Text index configuration (table property `text_index_columns`).
//!
//! Mirrors the vector index module: the shared [`IndexTableConfig`] wrapper
//! carries the column and the management knobs, the kind parameters
//! (tokenizer/positions/stored) are flattened next to them.

use futures::future::LocalBoxFuture;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::index::mutation::text_mutation_key;
use lakesoul_metadata::LakeSoulMetaDataError;
use lakesoul_metadata::index_catalog::{CommitMode, IndexCatalog, IndexCommitView};
use lakesoul_metadata::text_maintenance::TextMaintenanceClaim;
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_text::TextSplitEntry;
use lakesoul_vector::IndexKey;
use lakesoul_vector::rabitq::mutation::{
    MutationBatch, MutationCheckpoint, checkpoint_filename, delta_filename, load_state,
    write_checkpoint, write_delta,
};
use lakesoul_vector::rabitq::segment::IndexStore;
use lakesoul_vector::vector_commit::MAX_MUTATION_RECORDS;
use object_store::{ObjectStore, ObjectStoreExt};
use rootcause::compat::boxed_error::IntoBoxedError;
use rootcause::{bail, report};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

/// Test-only, one-shot fault injection for the CDC delta CAS path.  The
/// production code never sets this; unit/SQL tests use it to prove that a
/// losing `commit_with_mutations` race removes the sidecar it just wrote.
#[cfg(test)]
pub(crate) mod test_faults {
    use std::sync::Mutex;

    /// Pending injected conflicts as `(index prefix fragment, remaining)`.
    /// A list (rather than a single slot) lets tests that run in parallel
    /// register faults for their own table without consuming or overwriting
    /// another test's injected CAS failure.
    static TEXT_DELTA_COMMIT_CONFLICTS: Mutex<Vec<(String, usize)>> =
        Mutex::new(Vec::new());

    /// Pending injected shard-build panics as `(index prefix fragment,
    /// remaining)`.  Used to prove that one panicking shard does not discard
    /// the results of the other shards built on sibling worker threads.
    static TEXT_SHARD_BUILD_PANICS: Mutex<Vec<(String, usize)>> = Mutex::new(Vec::new());

    /// Pending injected publication-claim losses as `(index prefix fragment,
    /// remaining)`.  Used to prove that the commit fence's definite rollback
    /// cleans up split and sidecar objects just like a lost CAS race.
    static TEXT_DELTA_CLAIM_LOSSES: Mutex<Vec<(String, usize)>> = Mutex::new(Vec::new());

    pub(crate) fn fail_next_text_delta_commits(prefix_fragment: &str, count: usize) {
        TEXT_DELTA_COMMIT_CONFLICTS
            .lock()
            .unwrap()
            .push((prefix_fragment.to_string(), count));
    }

    pub(crate) fn fail_next_text_delta_claims(prefix_fragment: &str, count: usize) {
        TEXT_DELTA_CLAIM_LOSSES
            .lock()
            .unwrap()
            .push((prefix_fragment.to_string(), count));
    }

    pub(crate) fn panic_next_text_shard_build(prefix_fragment: &str, count: usize) {
        TEXT_SHARD_BUILD_PANICS
            .lock()
            .unwrap()
            .push((prefix_fragment.to_string(), count));
    }

    fn take_scoped_fault(faults: &Mutex<Vec<(String, usize)>>, prefix: &str) -> bool {
        let mut guard = faults.lock().unwrap();
        let Some(index) = guard.iter().position(|(fragment, remaining)| {
            *remaining > 0 && prefix.contains(fragment.as_str())
        }) else {
            return false;
        };
        guard[index].1 -= 1;
        if guard[index].1 == 0 {
            guard.remove(index);
        }
        true
    }

    pub(crate) fn take_text_shard_build_panic(prefix: &str) -> bool {
        take_scoped_fault(&TEXT_SHARD_BUILD_PANICS, prefix)
    }

    pub(crate) fn take_text_delta_commit_conflict(prefix: &str) -> bool {
        take_scoped_fault(&TEXT_DELTA_COMMIT_CONFLICTS, prefix)
    }

    pub(crate) fn take_text_delta_claim_lost(prefix: &str) -> bool {
        take_scoped_fault(&TEXT_DELTA_CLAIM_LOSSES, prefix)
    }
}
use tracing::warn;

use crate::Result;
use crate::index::build::{
    commit_if_non_empty, group_files_by_shard, group_shard_files, plan_shard_build,
};
use crate::index::config::{
    IndexTableConfig, index_columns_to_json, parse_index_columns,
    parse_index_from_table_properties,
};
use crate::index::gc::{gc_shard_now, should_run_write_gc};
use crate::index::store_for_files;
use lakesoul_io::index::commit::ResolvedIndex;

/// Property key holding the text index configurations (JSON).
pub const TEXT_INDEX_COLUMNS_KEY: &str = IndexKind::Text.property_key();

fn default_tokenizer() -> String {
    lakesoul_text::config::DEFAULT_TOKENIZER.to_string()
}

fn default_with_positions() -> bool {
    true
}

/// Text-specific parameters of one `text_index_columns` entry.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TextIndexParams {
    /// Tokenizer registered on the index (`jieba`, `default`, `en_stem`, ...).
    #[serde(default = "default_tokenizer")]
    pub tokenizer: String,
    /// Whether to index term positions (phrase queries).
    #[serde(default = "default_with_positions")]
    pub with_positions: bool,
    /// Whether to store the original text in the index.
    #[serde(default)]
    pub stored: bool,
}

impl Default for TextIndexParams {
    fn default() -> Self {
        Self {
            tokenizer: default_tokenizer(),
            with_positions: default_with_positions(),
            stored: false,
        }
    }
}

/// One entry of the `text_index_columns` table property.
pub type TextIndexTableConfig = IndexTableConfig<TextIndexParams>;

impl TextIndexTableConfig {
    /// Convert into the native text index configuration.
    pub fn to_text_index_config(&self) -> lakesoul_text::TextIndexConfig {
        lakesoul_text::TextIndexConfig {
            column_name: self.column.clone(),
            tokenizer: self.params.tokenizer.clone(),
            with_positions: self.params.with_positions,
            stored: self.params.stored,
        }
    }
}

/// Serialize configurations into the `text_index_columns` property value.
pub fn text_index_columns_to_json(configs: &[TextIndexTableConfig]) -> String {
    index_columns_to_json(configs)
}

/// The column segment of a text shard prefix.
///
/// `_text_index` is below the table root for an unpartitioned table, below a
/// partition directory for a partitioned table, and may additionally sit
/// beneath a compaction output directory.  It therefore cannot be located at
/// a fixed offset after the table path, but the first segment after
/// `/_text_index/` is always the indexed column.
pub(crate) fn text_index_column(prefix: &str) -> Option<&str> {
    let (_, tail) = prefix.split_once("/_text_index/")?;
    let column = tail.split('/').next()?;
    (!column.is_empty()).then_some(column)
}

/// Parse a `text_index_columns` property value.
pub fn parse_text_index_columns(raw: Option<&str>) -> Result<Vec<TextIndexTableConfig>> {
    parse_index_columns(raw)
}

/// Extract the text index configurations from a table's raw properties JSON.
pub fn parse_text_index_from_table_properties(
    properties_json: &str,
) -> Result<Vec<TextIndexTableConfig>> {
    parse_index_from_table_properties(properties_json, TEXT_INDEX_COLUMNS_KEY)
}

/// CDC change column from a table's raw properties JSON.
///
/// Only an explicit, non-empty `lakesoul_cdc_change_column` is treated as
/// CDC visibility. This matches the query-side SQL/Python readers, which do
/// not synthesize a default change column; using `use_cdc=true` alone must not
/// produce a CDC-visible proof for rows the reader would not filter.
pub fn cdc_column_from_table_properties(properties: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(properties).ok()?;
    value
        .get("lakesoul_cdc_change_column")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|column| !column.is_empty())
        .map(str::to_string)
}

fn properties_with_text_configs(
    properties: &str,
    configs: &[TextIndexTableConfig],
) -> Result<String> {
    let mut properties: serde_json::Value = if properties.trim().is_empty() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        serde_json::from_str(properties)?
    };
    let Some(object) = properties.as_object_mut() else {
        bail!("table properties are not a JSON object")
    };
    let existing = object.get(TEXT_INDEX_COLUMNS_KEY).map(|value| match value {
        serde_json::Value::String(raw) => raw.clone(),
        other => other.to_string(),
    });
    let existing = parse_text_index_columns(existing.as_deref())?;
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
    let mut merged: Vec<TextIndexTableConfig> = existing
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
        TEXT_INDEX_COLUMNS_KEY.to_string(),
        serde_json::Value::String(text_index_columns_to_json(&merged)),
    );
    Ok(serde_json::to_string(&properties)?)
}

/// Re-declare text indexes after a drop or on an existing table.
///
/// Writes the merged `text_index_columns` property with compare-and-swap,
/// invalidates the provider cache and clears drop tombstones for the declared
/// columns so the caller can build (or rebuild) their shards.
pub async fn declare_text_index(
    client: &lakesoul_metadata::MetaDataClient,
    table_name: &str,
    namespace: &str,
    configs: Vec<TextIndexTableConfig>,
) -> Result<()> {
    let Some(table_info) = client
        .get_table_info_by_table_name(table_name, namespace)
        .await?
    else {
        bail!("table '{namespace}.{table_name}' not found");
    };
    declare_text_index_for_table(client, &table_info, configs).await
}

/// [`declare_text_index`] for a table the caller already resolved.
pub async fn declare_text_index_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    configs: Vec<TextIndexTableConfig>,
) -> Result<()> {
    if configs.is_empty() {
        bail!("at least one text index config is required");
    }
    let table_id = table_info.table_id.clone();
    let namespace = table_info.table_namespace.clone();
    let table_name = table_info.table_name.clone();
    let mut table_info = table_info.clone();
    let mut declared = false;
    for _ in 0..3 {
        let properties = properties_with_text_configs(&table_info.properties, &configs)?;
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
                report!("table '{table_id}' disappeared while declaring text index")
            })?;
    }
    if !declared {
        bail!(
            "table '{table_id}' properties kept changing while declaring the \
             text index; retry"
        );
    }
    crate::catalog::metadata_cache::invalidate_table(&namespace, &table_name);
    // An explicit declaration claims its shards: clear a tombstone left by a
    // previous DROP INDEX so the build can publish again.
    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let columns: BTreeSet<&str> = configs
        .iter()
        .map(|config| config.column.as_str())
        .collect();
    for prefix in catalog.list_dropped_under(&table_info.table_path).await? {
        let Some(column) = text_index_column(&prefix) else {
            continue;
        };
        if columns.contains(column) {
            catalog.clear_dropped(&prefix).await?;
        }
    }
    Ok(())
}

/// Validate that a table schema can support the configured text indexes.
pub fn validate_text_index_configs(
    configs: &[TextIndexTableConfig],
    schema: &arrow::datatypes::Schema,
    primary_keys: &[String],
) -> Result<()> {
    use arrow::datatypes::DataType;
    if configs.is_empty() {
        return Ok(());
    }
    let Some(pk_column) = primary_keys.first() else {
        bail!(
            "a text index requires an id column: pass primary_keys=[...] \
             when creating a table with a text index (the index maps hits \
             to primary key values)"
        );
    };
    let Some(pk_index) = schema.index_of(pk_column).ok() else {
        bail!("text index primary key '{pk_column}' not found in table schema");
    };
    match schema.field(pk_index).data_type() {
        DataType::UInt64 | DataType::Int64 => {}
        other => bail!(
            "text index primary key '{pk_column}' must be UInt64 or Int64, got {other}"
        ),
    }
    for config in configs {
        let column = &config.column;
        config.management.validate(IndexKind::Text, column)?;
        if !lakesoul_text::is_supported(&config.params.tokenizer) {
            bail!(
                "text index column '{column}' uses unsupported tokenizer '{}'; \
                 supported: {}",
                config.params.tokenizer,
                lakesoul_text::SUPPORTED_TOKENIZERS.join(", ")
            );
        }
        let Some(column_index) = schema.index_of(column).ok() else {
            bail!("text index column '{column}' not found in table schema");
        };
        match schema.field(column_index).data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
            other => bail!(
                "text index column '{column}' must be Utf8, LargeUtf8 or Utf8View, got {other}"
            ),
        }
    }
    Ok(())
}

/// Whether an existing text commit's header was built with the exact
/// analyzer configuration we are about to write.  An unreadable legacy
/// header is treated as a mismatch so maintenance rebuilds it instead of
/// appending a delta with a possibly different analyzer.
pub(crate) fn text_header_matches(
    view: &IndexCommitView<TextSplitEntry>,
    expected: &lakesoul_text::TextIndexConfig,
) -> bool {
    serde_json::from_slice::<lakesoul_text::TextIndexConfig>(&view.header)
        .is_ok_and(|header| header == *expected)
}

/// One text index split artifact, converted for the catalog's opaque
/// transport type.
fn to_resolved_shard(
    prefix: &str,
    view: &IndexCommitView<TextSplitEntry>,
) -> Result<ResolvedIndex> {
    let segments = serde_json::to_value(&view.segments)
        .map_err(|error| report!("failed to serialize text index splits: {}", error))?;
    Ok(ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: prefix.to_string(),
        commit_id: view.commit_id,
        generation: view.generation,
        version: view.version,
        header: view.header.clone(),
        segments,
        mutation_head: view.mutation_head.clone(),
        mutation_records: view.mutation_records,
    })
}

/// Write one text mutation step (a delta or a merged checkpoint) at
/// `revision`, returning the new head and chain length.
///
/// The sidecar layout and chain semantics are shared with the vector index;
/// only the key encoding is text-specific.  Empty key sets inherit the current
/// chain, which lets an empty CDC delta commit coverage without changing
/// document validity.
async fn write_text_mutation(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    generation: u64,
    current_head: Option<&str>,
    current_records: u32,
    base_version: u64,
    revision: u64,
    ids: &[u64],
) -> Result<(Option<String>, u32)> {
    if current_head.is_some() != (current_records > 0) {
        return Err(report!(
            "inconsistent text mutation chain at '{index_prefix}': \
             head present={}, records={current_records}",
            current_head.is_some()
        ));
    }
    if ids.is_empty() {
        return Ok((current_head.map(str::to_string), current_records));
    }
    let mut keys: Vec<IndexKey> = ids.iter().copied().map(text_mutation_key).collect();
    keys.sort_unstable();
    keys.dedup();
    let istore = IndexStore::new(
        store.clone(),
        index_prefix.trim_end_matches('/').to_string(),
    );
    let txid = uuid::Uuid::new_v4().simple().to_string();
    let merge_into_checkpoint =
        current_head.is_some() && current_records >= MAX_MUTATION_RECORDS;
    if merge_into_checkpoint {
        let head = current_head.unwrap_or_default();
        let mut state = load_state(&istore, Some(head), current_records, base_version)
            .await
            .map_err(|error| {
                report!(
                    "failed to load the text mutation chain at '{index_prefix}': {error}"
                )
            })?;
        state.apply_delta(revision, &keys);
        let checkpoint = MutationCheckpoint::new(revision, state.entries().to_vec());
        let key = checkpoint_filename(generation, &txid);
        write_checkpoint(&istore, &key, &checkpoint)
            .await
            .map_err(|error| {
                report!(
                    "failed to write the text mutation checkpoint at '{index_prefix}': {error}"
                )
            })?;
        Ok((Some(key), 1))
    } else {
        let batch = MutationBatch::new(revision, current_head.map(str::to_string), keys);
        let key = delta_filename(generation, &txid);
        write_delta(&istore, &key, &batch).await.map_err(|error| {
            report!(
                "failed to write the text mutation delta at '{index_prefix}': {error}"
            )
        })?;
        Ok((Some(key), current_records + 1))
    }
}

/// Whether a resolved text commit is a sound base for another delta,
/// validated over the files the commit already claims to cover.
///
/// The proof covers the commit's own file set rather than the whole active
/// set, so a legacy full snapshot or an incremental commit with a pending
/// tail both qualify.  Every covered file must still be active; otherwise the
/// commit indexes rows that were rewritten away and must be rebuilt.  A
/// caller that needs coverage of the whole active set (query readiness) still
/// uses the public proof with all active files.
///
/// CDC commits use [`lakesoul_text::text_cdc_incremental_ready`].  A non-CDC
/// commit uses [`lakesoul_text::text_mutation_incremental_ready`] when it has
/// a mutation chain (overlapping plain upserts), and the existing
/// [`lakesoul_text::text_index_only_cover`] proof otherwise (append-only clean
/// chains and single exact-cover snapshots).
pub(crate) fn text_base_ready(
    view: &IndexCommitView<TextSplitEntry>,
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    // Multi-split build groups record the same complete data-file set on
    // every part; deduplicate it before passing the covered set to the
    // group-aware proof (which expects each file exactly once).
    let mut seen = HashSet::new();
    let covered: Vec<String> = view
        .segments
        .iter()
        .flat_map(|split| split.data_files.iter())
        .filter(|file| seen.insert(file.as_str()))
        .cloned()
        .collect();
    let active: HashSet<&str> = active_files.iter().map(String::as_str).collect();
    if covered.is_empty() || !covered.iter().all(|file| active.contains(file.as_str())) {
        return false;
    }
    if cdc_column.is_some() || view.mutation_head.is_some() || view.mutation_records > 0 {
        lakesoul_text::text_mutation_incremental_ready(
            &view.segments,
            &covered,
            cdc_column,
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        )
    } else {
        lakesoul_text::text_index_only_cover(&view.segments, &covered, None)
    }
}

/// Whether a resolved CDC text commit is a sound base for another delta.
///
/// Non-CDC callers use [`text_base_ready`] instead.  Kept as the CDC-specific
/// entry point because the CDC rebuild path treats a false proof as a
/// correctness failure that must be repaired even in `rebuild_mode = none`.
pub(crate) fn text_cdc_base_ready(
    view: &IndexCommitView<TextSplitEntry>,
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    let Some(column) = cdc_column else {
        return true;
    };
    // Multi-split build groups record the same complete data-file set on
    // every part; deduplicate it before passing the covered set to the
    // group-aware proof (which expects each file exactly once).
    let mut seen = HashSet::new();
    let covered: Vec<String> = view
        .segments
        .iter()
        .flat_map(|split| split.data_files.iter())
        .filter(|file| seen.insert(file.as_str()))
        .cloned()
        .collect();
    let active: HashSet<&str> = active_files.iter().map(String::as_str).collect();
    !covered.is_empty()
        && covered.iter().all(|file| active.contains(file.as_str()))
        && lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &covered,
            Some(column),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        )
}

/// Whether an object file in a text shard directory belongs to the index.
fn is_text_split_file(name: &str) -> bool {
    name.ends_with(".split")
}

/// Sweep superseded generation objects of one text shard.
///
/// The unified maintenance runner calls this as an idle/periodic retention
/// sweep so that generations left behind by write-amortized GC are reclaimed
/// even when no further write rebuilds the shard.
pub(crate) async fn gc_text_shard(
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<TextSplitEntry>,
    prefix: &str,
    grace: Duration,
    keep_generations: usize,
) -> crate::Result<crate::index::gc::IndexGcReport> {
    gc_shard_now(
        store,
        catalog,
        prefix,
        grace,
        keep_generations,
        &is_text_split_file,
    )
    .await
}

/// Internal diagnostic knob: bound on concurrent text-shard builds.
///
/// Not a user-facing table property.  `1` forces the historical serial path;
/// unset uses the RSS-bounded default.  Mainly for benchmarks and tests that
/// need to isolate the effect of shard parallelism; never documented as a user
/// tuning parameter.
const ENV_TEXT_MAINT_JOBS: &str = "LAKESOUL_TEXT_MAINT_JOBS";

/// Default number of concurrent shard builds for tables with at most four
/// shards.
///
/// Three jobs on 4 buckets measured 433.8 MiB VmHWM against a 394.2 MiB
/// baseline (+10.0%), so the small-table default stays at two jobs: across
/// two clean 80-round runs it used 332.4-383.8 MiB (-15.7% to -2.7%) with a
/// 1.50-1.53x median and 1.51x mean maintenance speedup.
const DEFAULT_TEXT_MAINT_JOBS_SMALL: usize = 2;

/// Default number of concurrent shard builds for tables with more than four
/// shards.
///
/// Each concurrent shard build holds its own Tantivy writer (128 MiB budget)
/// plus split-upload buffers, so CPU-wide parallelism inflates peak RSS far
/// beyond the maintenance baseline (SciFact 2k, 80 rounds: 4 jobs on 4 buckets
/// +18.7% VmHWM, 8 jobs on 8 buckets +61.0%, 16 jobs on 16 buckets +105.8%).
/// Three jobs keep every 8/16/32-bucket measurement within the 10% RSS budget
/// while building shards on independent OS threads in parallel.  Final
/// 80-round runs: 8 buckets 446.1 MiB (+8.5%) / 1.88x median, 16 buckets
/// 420.7 MiB (+6.7%) / 1.90x, 32 buckets 430.9 MiB (+1.0%) / 2.01x; separate
/// 40-round probes measured 397.0 / 427.2 / 412.2 MiB, so the 8-bucket peak
/// has the least headroom against the 10% line.  The diagnostic
/// [`ENV_TEXT_MAINT_JOBS`] override remains available for measurements.
const DEFAULT_TEXT_MAINT_JOBS: usize = 3;

fn default_text_maint_jobs(shard_count: usize) -> usize {
    if shard_count <= 4 {
        DEFAULT_TEXT_MAINT_JOBS_SMALL
    } else {
        DEFAULT_TEXT_MAINT_JOBS
    }
}

/// Internal diagnostic knob: print per-shard start/end and phase timings to
/// stderr so a benchmark can prove which shards actually overlapped.
const ENV_TEXT_MAINT_TRACE: &str = "LAKESOUL_TEXT_MAINT_TRACE";

fn text_maint_trace() -> bool {
    std::env::var_os(ENV_TEXT_MAINT_TRACE).is_some_and(|value| !value.is_empty())
}

fn unix_epoch_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64() * 1000.0)
        .unwrap_or(0.0)
}

fn thread_label() -> String {
    std::thread::current()
        .name()
        .unwrap_or("<unnamed>")
        .to_string()
}

/// Number of shard builds to run at once.
///
/// Defaults to [`default_text_maint_jobs`] (two independent shard builds for
/// small tables, three for larger ones, capped by the shard count) to respect
/// the maintenance RSS budget; the internal [`ENV_TEXT_MAINT_JOBS`] knob can
/// force serial (`1`) or a wider diagnostic bound.  Values never exceed the
/// number of shards.
fn text_shard_jobs(shard_count: usize) -> usize {
    if shard_count <= 1 {
        return 1;
    }
    let configured = std::env::var(ENV_TEXT_MAINT_JOBS)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|jobs| *jobs > 0);
    configured
        .unwrap_or_else(|| default_text_maint_jobs(shard_count))
        .clamp(1, shard_count)
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic payload".to_string())
}

/// Shared, immutable inputs for building one text index shard.
///
/// A shard has its own index prefix, commit history, and mutation chain, so
/// multiple shards can be built without sharing mutable state.  The context is
/// owned by `Arc` because parallel shard builds run on dedicated OS threads
/// that each enter the process-wide IO runtime
/// ([`lakesoul_io::session::GLOBAL_RUNTIME`]).
struct ShardBuildContext {
    store: Arc<dyn ObjectStore>,
    catalog: IndexCatalog<TextSplitEntry>,
    config: TextIndexTableConfig,
    config_for_build: lakesoul_text::TextIndexConfig,
    pk_column: String,
    object_store_options: HashMap<String, String>,
    cdc_column: Option<String>,
    cdc_mode: bool,
    auto_rebuild: bool,
    management: crate::index::config::IndexManagementConfig,
    shard_all_files: Option<Arc<HashMap<String, Vec<String>>>>,
    /// Maintenance claim that must still be valid when a split is published.
    claim: Option<TextMaintenanceClaim>,
    /// Set by the claim heartbeat if the lease is lost during the build.
    cancelled: Option<Arc<AtomicBool>>,
}

/// Build, commit, and optionally GC one text index shard.
///
/// Returns `Ok(1)` when a split was committed, `Ok(0)` when the shard needed
/// no commit (for example a CDC shard whose active files are unavailable), and
/// a formatted `Err` for a real build/commit failure.  The caller aggregates
/// failures so one broken shard does not hide the others.
async fn build_text_shard(
    ctx: Arc<ShardBuildContext>,
    partition_desc: String,
    bucket: u32,
    bucket_files: Vec<String>,
) -> std::result::Result<usize, String> {
    let prefix = lakesoul_io::index::prefix::shard_index_prefix(
        &bucket_files,
        IndexKind::Text,
        &ctx.config.column,
    );
    #[cfg(test)]
    if test_faults::take_text_shard_build_panic(&prefix) {
        panic!("injected text shard build panic at {prefix}");
    }
    let resolve_started = std::time::Instant::now();
    let resolved = match ctx.catalog.resolve(&prefix).await {
        Ok(view) => view,
        Err(error) => {
            return Err(format!(
                "partition {partition_desc:?} bucket {bucket}: failed to resolve index: {error}"
            ));
        }
    };
    let resolve_ms = resolve_started.elapsed().as_secs_f64() * 1000.0;
    // A commit built with a different analyzer must never receive a
    // delta: that would mix tokenizers/positions/stored columns inside
    // one shard.  Rebuild it from every active file instead, even when
    // `rebuild_mode` is `none` and the source version did not change.
    let config_mismatch = resolved
        .as_ref()
        .is_some_and(|view| !text_header_matches(view, &ctx.config_for_build));
    let full_shard_files = ctx
        .shard_all_files
        .as_ref()
        .and_then(|files| files.get(&prefix).cloned());
    if config_mismatch && full_shard_files.is_none() {
        return Err(format!(
            "partition {partition_desc:?} bucket {bucket}: text analyzer configuration changed, but active shard files are unavailable for a full rebuild"
        ));
    }
    if ctx.cdc_mode && full_shard_files.is_none() {
        warn!(
            index = %prefix,
            "skipping CDC text index build: active shard files are unavailable"
        );
        return Ok(0);
    }
    // Compaction: once the accumulated delta history of a shard
    // outweighs its compacted base, rebuild it from all active files
    // into a fresh build group (one split, or several when the ordered
    // non-CDC builder rotates at the configured target).  The drift rule
    // applies to both CDC and non-CDC shards; when a mutation chain exists,
    // its distinct stale
    // keys are also compared with the live document count so that
    // delete-only and empty-text histories compact even though they add
    // no delta documents.
    //
    // Analyzer changes, an incomplete/malformed build-group layout, an
    // unusable base proof, and a corrupt mutation chain force a rebuild.
    // CDC shards always repair an unusable proof because their query path
    // fails closed; non-CDC shards repair one in auto mode (healing legacy
    // overlapping chains and active-file rewrites), and always repair a
    // corrupt chain because appending to it cannot restore a loadable
    // chain.  A malformed layout is rebuilt in every mode: appending to an
    // incomplete group would only preserve the layout every query rejects.
    // A fresh shard is rebuilt by `plan_shard_build` regardless.
    // The drift ratio comes from the commit already resolved above, so
    // the rebuild decision costs no extra metadata round trip; only the
    // mutation stale-key check reads the sidecar.
    let layout_invalid = resolved
        .as_ref()
        .is_some_and(|view| !lakesoul_text::text_split_groups_valid(&view.segments));
    if layout_invalid {
        warn!(
            index = %prefix,
            "text index build groups are incomplete or malformed; rebuilding the shard"
        );
    }
    let mut proof_rebuild = layout_invalid;
    let mut stale_rebuild = false;
    if !config_mismatch {
        match resolved.as_ref() {
            None => {
                // plan_shard_build turns a missing commit into a rebuild;
                // keep the CDC flag for parity with the previous path.
                proof_rebuild = ctx.cdc_mode;
            }
            Some(view) => {
                let active_files = full_shard_files.as_deref().unwrap_or(&[]);
                let check_base =
                    ctx.cdc_mode || (ctx.auto_rebuild && !active_files.is_empty());
                if check_base {
                    let base_ready = if ctx.cdc_mode {
                        text_cdc_base_ready(view, active_files, ctx.cdc_column.as_deref())
                    } else {
                        text_base_ready(view, active_files, None)
                    };
                    if !base_ready {
                        proof_rebuild = true;
                    }
                }
                if !proof_rebuild {
                    // Validate the existing chain before extending it.
                    // A missing or corrupt sidecar must not be appended
                    // to even when `rebuild_mode = none`: that would
                    // commit a delta whose parent cannot be loaded, and
                    // every query would fall back until a full rebuild.
                    // Auto mode also reuses this loaded state for the
                    // stale-key consolidation check below, so the extra
                    // read is not on the benchmark's hot path.
                    let istore = IndexStore::new(
                        ctx.store.clone(),
                        prefix.trim_end_matches('/').to_string(),
                    );
                    let mutation_state = match view.mutation_head.as_deref() {
                        Some(head) => match load_state(
                            &istore,
                            Some(head),
                            view.mutation_records,
                            view.version,
                        )
                        .await
                        {
                            Ok(state) => Some(state),
                            Err(error) => {
                                warn!(
                                    index = %prefix,
                                    "cannot load text mutation chain; rebuilding shard: {error}"
                                );
                                proof_rebuild = true;
                                None
                            }
                        },
                        None => {
                            if view.mutation_records != 0 {
                                warn!(
                                    index = %prefix,
                                    "text mutation chain has {} records but no head; rebuilding shard",
                                    view.mutation_records
                                );
                                proof_rebuild = true;
                            }
                            None
                        }
                    };
                    if !proof_rebuild
                        && ctx.auto_rebuild
                        && full_shard_files
                            .as_ref()
                            .is_some_and(|files| !files.is_empty())
                    {
                        let live_docs: u64 =
                            view.segments.iter().map(|split| split.num_docs).sum();
                        if lakesoul_text::drift_exceeds_threshold(
                            &view.segments,
                            ctx.management.max_delta_ratio,
                        ) {
                            stale_rebuild = true;
                        } else if let Some(state) = &mutation_state {
                            // At or above the ratio: at the default
                            // ratio of 1.0 this fires when every
                            // physical document's key has been mutated.
                            // With a non-empty base that guarantees
                            // stale base documents and reclaims
                            // delete-only histories that produce no
                            // delta documents.
                            // `live_docs > 0` is the only guard: a
                            // base that became empty (all rows
                            // deleted) is still compacted once new
                            // inserts live only in deltas, so such a
                            // shard re-establishes a base instead of
                            // growing splits forever.
                            stale_rebuild = live_docs > 0
                                && state.entry_count() as f32 / live_docs as f32
                                    >= ctx.management.max_delta_ratio;
                        }
                    }
                }
            }
        }
    }
    let should_rebuild = config_mismatch || proof_rebuild || stale_rebuild;
    // The heal-from-scratch fallback below must read the whole shard,
    // not just the new files of a delta build.
    let rebuild_files = full_shard_files
        .clone()
        .unwrap_or_else(|| bucket_files.clone());
    let plan = plan_shard_build(
        resolved.as_ref(),
        should_rebuild,
        full_shard_files,
        bucket_files,
    );
    let mut builder = lakesoul_io::text::builder::TextShardIndexBuilder::new(
        ctx.store.clone(),
        ctx.config_for_build.clone(),
        plan.files.clone(),
        ctx.pk_column.clone(),
        ctx.object_store_options.clone().into(),
        None,
    );
    if let Some(cdc) = ctx.cdc_column.as_deref() {
        builder = builder.with_cdc_column(cdc);
    }
    if let Some(cancelled) = &ctx.cancelled {
        builder = builder.with_cancellation(Arc::clone(cancelled));
    }
    if let Some(view) = &plan.base {
        builder =
            builder.with_base(to_resolved_shard(&prefix, view).map_err(|error| {
                format!("partition {partition_desc:?} bucket {bucket}: {error}")
            })?);
    }
    let mut commit_mode = plan.mode;
    let build_started = std::time::Instant::now();
    let mut outcome = match builder.build().await {
        Ok(outcome) => outcome,
        Err(error) if commit_mode == CommitMode::Delta => {
            // The resolved commit points at files that no longer
            // exist; heal by rebuilding the shard from all of its
            // active data files instead of failing the write.
            warn!(
                "incremental text index build for '{prefix}' failed ({error}); \
                 rebuilding the shard from scratch"
            );
            commit_mode = CommitMode::Rebuild;
            let mut fallback_builder =
                lakesoul_io::text::builder::TextShardIndexBuilder::new(
                    ctx.store.clone(),
                    ctx.config_for_build.clone(),
                    rebuild_files,
                    ctx.pk_column.clone(),
                    ctx.object_store_options.clone().into(),
                    None,
                );
            if let Some(cdc) = ctx.cdc_column.as_deref() {
                fallback_builder = fallback_builder.with_cdc_column(cdc);
            }
            if let Some(cancelled) = &ctx.cancelled {
                fallback_builder =
                    fallback_builder.with_cancellation(Arc::clone(cancelled));
            }
            match fallback_builder.build().await {
                Ok(outcome) => outcome,
                Err(error) => {
                    return Err(format!(
                        "partition {partition_desc:?} bucket {bucket}: {error}"
                    ));
                }
            }
        }
        Err(error) => {
            return Err(format!(
                "partition {partition_desc:?} bucket {bucket}: {error}"
            ));
        }
    };
    let build_ms = build_started.elapsed().as_secs_f64() * 1000.0;
    let commit_started = std::time::Instant::now();
    // Stamp the commit revision on every new split before publishing.
    // Query-side mutation filtering compares each split's birth
    // revision with the latest mutation revision of a key; a full
    // rebuild starts a new generation at version 1, and an incremental
    // commit lands at the base version plus one.
    let birth_version = match commit_mode {
        CommitMode::Rebuild => 1,
        CommitMode::Delta => plan.base.as_ref().map(|view| view.version + 1).unwrap_or(1),
    };
    for split in &mut outcome.new_splits {
        split.birth_version = birth_version;
    }
    let mut cleanup_mutation: Option<String> = None;
    // A definite CAS rollback also leaves every split written for the
    // stale base unreferenced.  Delete them together with the mutation
    // sidecar so a lost race does not accumulate orphan `.split`
    // objects until the GC grace window expires.
    let mut cleanup_splits = false;
    // A CDC delta always publishes a mutation sidecar (including
    // delete-only/empty-text deltas).  A non-CDC overlapping delta does too:
    // its raw keys hide superseded copies in earlier splits.  An all-empty
    // non-CDC delta now publishes an empty split carrying its file coverage,
    // so the mutation chain and coverage commit together instead of leaving a
    // permanently pending tail.
    let mutation_delta = ctx.cdc_mode
        || (!outcome.mutation_keys.is_empty() && !outcome.new_splits.is_empty());
    let delta_kind = if ctx.cdc_mode {
        "CDC"
    } else {
        "mutation-backed"
    };
    let commit_result: Result<bool> = if commit_mode == CommitMode::Delta
        && mutation_delta
    {
        if outcome.new_splits.is_empty() && outcome.mutation_keys.is_empty() {
            Ok(false)
        } else {
            match plan.base.as_ref() {
                None => Err(report!(
                    "{delta_kind} text delta commit at '{prefix}' is missing its base commit"
                )),
                Some(base) => {
                    let revision = base.version + 1;
                    let mutation = write_text_mutation(
                        &ctx.store,
                        &prefix,
                        base.generation,
                        base.mutation_head.as_deref(),
                        base.mutation_records,
                        base.version,
                        revision,
                        &outcome.mutation_keys,
                    )
                    .await;
                    match mutation {
                        Ok((mutation_head, mutation_records)) => {
                            // If the commit loses its CAS race, the
                            // sidecar written above is unreferenced.
                            // Remember it so the error path can drop it
                            // instead of leaving an orphan object in the
                            // live generation's mutation directory.
                            if mutation_head.as_deref() != base.mutation_head.as_deref() {
                                cleanup_mutation = mutation_head.clone();
                            }
                            #[cfg(test)]
                            let inject_conflict = {
                                let conflict =
                                    test_faults::take_text_delta_commit_conflict(&prefix);
                                if conflict {
                                    cleanup_mutation = mutation_head.clone();
                                    cleanup_splits = true;
                                }
                                conflict
                            };
                            #[cfg(not(test))]
                            let inject_conflict = false;
                            #[cfg(test)]
                            let inject_claim_lost = ctx.claim.is_some()
                                && test_faults::take_text_delta_claim_lost(&prefix);
                            #[cfg(not(test))]
                            let inject_claim_lost = false;
                            let commit_outcome = if inject_claim_lost {
                                Err::<(), LakeSoulMetaDataError>(
                                    LakeSoulMetaDataError::TextMaintenanceClaimLost,
                                )
                            } else if inject_conflict {
                                Err::<(), LakeSoulMetaDataError>(
                                    LakeSoulMetaDataError::IndexVersionConflict {
                                        expected_generation: base.generation,
                                        expected_version: base.version,
                                        actual_generation: base.generation,
                                        actual_version: base.version + 1,
                                    },
                                )
                            } else if let Some(claim) = ctx.claim.as_ref() {
                                ctx.catalog
                                    .commit_with_mutations_and_text_claim(
                                        &prefix,
                                        &outcome.header,
                                        &outcome.new_splits,
                                        CommitMode::Delta,
                                        (base.generation, base.version),
                                        mutation_head,
                                        mutation_records,
                                        claim,
                                    )
                                    .await
                                    .map(|_| ())
                            } else {
                                ctx.catalog
                                    .commit_with_mutations(
                                        &prefix,
                                        &outcome.header,
                                        &outcome.new_splits,
                                        CommitMode::Delta,
                                        (base.generation, base.version),
                                        mutation_head,
                                        mutation_records,
                                    )
                                    .await
                                    .map(|_| ())
                            };
                            commit_outcome
                                .map(|_| true)
                                .map_err(|error| {
                                    // A version conflict is a definite
                                    // transaction rollback, so the
                                    // sidecar written above is
                                    // unreferenced and safe to drop.
                                    // Other commit errors may be
                                    // ambiguous (the transaction could
                                    // have landed before the reply was
                                    // lost); keep the sidecar because a
                                    // committed head may reference it.
                                    // Such an orphan is bounded and is
                                    // reclaimed when the generation is
                                    // dropped by a later rebuild/GC.
                                    if matches!(
                                        error,
                                        LakeSoulMetaDataError::IndexVersionConflict { .. }
                                            | LakeSoulMetaDataError::TextMaintenanceClaimLost
                                    ) {
                                        cleanup_splits = true;
                                    } else {
                                        cleanup_mutation = None;
                                    }
                                    report!(
                                        "failed to commit {delta_kind} text delta at '{prefix}': {error}"
                                    )
                                })
                        }
                        Err(error) => Err(error),
                    }
                }
            }
        }
    } else if let Some(claim) = ctx.claim.as_ref() {
        if outcome.new_splits.is_empty() {
            Ok(false)
        } else {
            #[cfg(test)]
            let inject_claim_lost = test_faults::take_text_delta_claim_lost(&prefix);
            #[cfg(not(test))]
            let inject_claim_lost = false;
            let commit_result = if inject_claim_lost {
                Err(LakeSoulMetaDataError::TextMaintenanceClaimLost)
            } else {
                ctx.catalog
                    .commit_with_text_claim(
                        &prefix,
                        &outcome.header,
                        &outcome.new_splits,
                        commit_mode,
                        claim,
                    )
                    .await
                    .map(|_| true)
            };
            commit_result.map_err(|error| {
                if matches!(
                    error,
                    LakeSoulMetaDataError::IndexVersionConflict { .. }
                        | LakeSoulMetaDataError::TextMaintenanceClaimLost
                ) {
                    cleanup_splits = true;
                }
                report!("failed to commit index at '{prefix}': {error}")
            })
        }
    } else {
        commit_if_non_empty(
            &ctx.catalog,
            &prefix,
            &outcome.header,
            &outcome.new_splits,
            commit_mode,
        )
        .await
    };
    match commit_result {
        Ok(true) => {}
        Ok(false) => return Ok(0),
        Err(error) => {
            if let Some(key) = cleanup_mutation.take() {
                let object = object_store::path::Path::from(format!(
                    "{}/{}",
                    prefix.trim_end_matches('/'),
                    key
                ));
                if let Err(cleanup_error) = ctx.store.delete(&object).await {
                    warn!(
                        index = %prefix,
                        "failed to clean up unreferenced text mutation '{key}': {cleanup_error}"
                    );
                }
            }
            if cleanup_splits {
                for split in &outcome.new_splits {
                    let object = object_store::path::Path::from(format!(
                        "{}/{}",
                        prefix.trim_end_matches('/'),
                        split.filename
                    ));
                    if let Err(cleanup_error) = ctx.store.delete(&object).await {
                        warn!(
                            index = %prefix,
                            split = %split.filename,
                            "failed to clean up unreferenced text split '{}': {cleanup_error}",
                            split.filename
                        );
                    }
                }
            }
            return Err(format!(
                "partition {partition_desc:?} bucket {bucket}: {error}"
            ));
        }
    }
    let commit_ms = commit_started.elapsed().as_secs_f64() * 1000.0;
    let mut gc_ms = 0.0;
    if ctx.management.gc_enabled && should_run_write_gc(ctx.management.gc_grace_seconds) {
        let gc_started = std::time::Instant::now();
        if let Err(error) = gc_shard_now(
            &ctx.store,
            &ctx.catalog,
            &prefix,
            Duration::from_secs(ctx.management.gc_grace_seconds),
            ctx.management.gc_keep_generations,
            &is_text_split_file,
        )
        .await
        {
            warn!("text index gc failed for '{prefix}': {error}");
        }
        gc_ms = gc_started.elapsed().as_secs_f64() * 1000.0;
    }
    debug!(
        prefix = %prefix,
        rebuilt = should_rebuild,
        resolve_ms,
        build_ms,
        commit_ms,
        gc_ms,
        "text index shard updated"
    );
    if text_maint_trace() {
        eprintln!(
            "text_maint_trace shard_phases prefix={prefix} rebuilt={should_rebuild} resolve_ms={resolve_ms:.3} build_ms={build_ms:.3} commit_ms={commit_ms:.3} gc_ms={gc_ms:.3} new_splits={} mutation_keys={}",
            outcome.new_splits.len(),
            outcome.mutation_keys.len()
        );
    }
    Ok(1)
}

/// Wrap one shard build with optional per-shard overlap tracing.
async fn build_text_shard_traced(
    ctx: Arc<ShardBuildContext>,
    partition_desc: String,
    bucket: u32,
    bucket_files: Vec<String>,
) -> std::result::Result<usize, String> {
    if !text_maint_trace() {
        return build_text_shard(ctx, partition_desc, bucket, bucket_files).await;
    }
    let prefix = lakesoul_io::index::prefix::shard_index_prefix(
        &bucket_files,
        IndexKind::Text,
        &ctx.config.column,
    );
    let started = std::time::Instant::now();
    eprintln!(
        "text_maint_trace shard_start prefix={prefix} partition={partition_desc:?} bucket={bucket} thread={} epoch_ms={:.3}",
        thread_label(),
        unix_epoch_ms()
    );
    let result = build_text_shard(ctx, partition_desc, bucket, bucket_files).await;
    let wall_ms = started.elapsed().as_secs_f64() * 1000.0;
    match &result {
        Ok(count) => eprintln!(
            "text_maint_trace shard_end prefix={prefix} ok={count} wall_ms={wall_ms:.3} epoch_ms={:.3}",
            unix_epoch_ms()
        ),
        Err(error) => eprintln!(
            "text_maint_trace shard_end prefix={prefix} err={error:?} wall_ms={wall_ms:.3} epoch_ms={:.3}",
            unix_epoch_ms()
        ),
    }
    result
}

/// Build independent shards on a bounded pool of OS threads.
///
/// Each worker enters the process-wide IO runtime for its shard build, so
/// connections and background tasks created during the build are driven by
/// that long-lived runtime.  A per-build runtime would drop connections that
/// the shared bb8 pool still holds and poison concurrent vector maintenance
/// with `connection closed` (r37).  Building on dedicated threads, rather than
/// polling non-`Send` builder futures cooperatively on one task, lets Tantivy
/// indexing, split uploads and metadata round trips of different shards
/// actually overlap.
///
/// The returned vector is in shard order so failure aggregation is
/// deterministic; every shard is attempted even when another one fails.
async fn run_shard_builds_parallel(
    context: Arc<ShardBuildContext>,
    shards: Vec<crate::index::build::ShardFiles>,
    jobs: usize,
) -> Vec<std::result::Result<usize, String>> {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let total = shards.len();
    let jobs = jobs.clamp(1, total.max(1));
    let started = std::time::Instant::now();
    if text_maint_trace() {
        eprintln!(
            "text_maint_trace parallel_begin shards={total} jobs={jobs} caller_thread={} epoch_ms={:.3}",
            thread_label(),
            unix_epoch_ms()
        );
    }
    let worker_context = Arc::clone(&context);
    let join = tokio::task::spawn_blocking(move || {
        let next = AtomicUsize::new(0);
        let collected: Mutex<Vec<(usize, std::result::Result<usize, String>)>> =
            Mutex::new(Vec::with_capacity(total));
        // Scoped OS threads keep the fan-out independent of the caller
        // runtime's blocking-pool size (GLOBAL_RUNTIME allows only 16 blocking
        // threads) while still joining every worker before returning.
        let spawn_errors = std::thread::scope(|scope| {
            let mut spawn_errors = Vec::new();
            for slot in 0..jobs {
                let context = Arc::clone(&worker_context);
                let shards = &shards;
                let next = &next;
                let collected = &collected;
                let spawned = std::thread::Builder::new()
                    .name(format!("text-maint-{slot}"))
                    .spawn_scoped(scope, move || {
                        loop {
                            let index = next.fetch_add(1, Ordering::Relaxed);
                            let Some(shard) = shards.get(index) else {
                                break;
                            };
                            // Isolate a panicking shard so the remaining shards
                            // still complete and the caller reports one aggregated
                            // failure instead of losing all results.
                            let result = std::panic::catch_unwind(
                                std::panic::AssertUnwindSafe(|| {
                                    lakesoul_io::session::GLOBAL_RUNTIME.block_on(
                                        build_text_shard_traced(
                                            Arc::clone(&context),
                                            shard.partition_desc.clone(),
                                            shard.bucket,
                                            shard.files.clone(),
                                        ),
                                    )
                                }),
                            )
                            .unwrap_or_else(|payload| {
                                Err(format!(
                                    "partition {:?} bucket {}: shard build panicked: {}",
                                    shard.partition_desc,
                                    shard.bucket,
                                    panic_payload_message(payload.as_ref()),
                                ))
                            });
                            collected
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .push((index, result));
                        }
                    });
                if let Err(error) = spawned {
                    spawn_errors.push(format!("worker {slot}: {error}"));
                }
            }
            spawn_errors
        });
        if !spawn_errors.is_empty() && text_maint_trace() {
            eprintln!(
                "text_maint_trace parallel_spawn_errors count={} details={:?}",
                spawn_errors.len(),
                spawn_errors
            );
        }
        let mut ordered: Vec<Option<std::result::Result<usize, String>>> =
            (0..total).map(|_| None).collect();
        for (index, result) in collected
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
        {
            if let Some(slot) = ordered.get_mut(index) {
                *slot = Some(result);
            }
        }
        ordered
            .into_iter()
            .enumerate()
            .map(|(index, result)| {
                result.unwrap_or_else(|| {
                    let detail = if spawn_errors.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", spawn_errors.join("; "))
                    };
                    Err(format!(
                        "shard {index} was not built because no worker thread ran{detail}"
                    ))
                })
            })
            .collect::<Vec<_>>()
    });
    let results = match join.await {
        Ok(results) => results,
        Err(error) => {
            let failure = format!("parallel text shard build task failed: {error}");
            (0..total).map(|_| Err(failure.clone())).collect()
        }
    };
    if text_maint_trace() {
        let built = results.iter().filter(|result| result.is_ok()).count();
        let failed = total.saturating_sub(built);
        eprintln!(
            "text_maint_trace parallel_end shards={total} jobs={jobs} ok={built} failed={failed} wall_ms={:.3} caller_thread={} epoch_ms={:.3}",
            started.elapsed().as_secs_f64() * 1000.0,
            thread_label(),
            unix_epoch_ms()
        );
    }
    results
}

/// Build (or incrementally update) the text index for newly committed files
/// of a write, then optionally garbage collect.
///
/// Files are grouped by `(partition_desc, hash_bucket_id)`; each group is one
/// index shard.  An existing commit receives a delta split built from the new
/// files; a fresh shard (or a rebuilt one) reads all of its active files.
/// Stale splits are harmless for correctness (the reader verifies candidates
/// against the current rows exactly) and are compacted away once the shard's
/// delta history outweighs its compacted base (`max_delta_ratio`).
/// Multiple shards are built on dedicated OS threads with a bounded fan-out so
/// a wide hash-bucketed table does not serialize independent shard builds.
/// Each worker enters the process-wide `GLOBAL_RUNTIME`, keeping the shared
/// metadata pool's connections on a long-lived runtime (r37).
pub fn auto_build_text_index<'a>(
    configs: &'a [TextIndexTableConfig],
    primary_keys: &'a [String],
    object_store_options: &'a HashMap<String, String>,
    partition_files: &'a HashMap<String, (Vec<String>, u64)>,
    all_active_files: Option<&'a [String]>,
    cdc_column: Option<&'a str>,
    catalog: &'a IndexCatalog<TextSplitEntry>,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(auto_build_text_index_impl(
        configs,
        primary_keys,
        object_store_options,
        partition_files,
        all_active_files,
        cdc_column,
        catalog,
        None,
        None,
    ));
    future
}

/// Like [`auto_build_text_index`], additionally fencing publication with the
/// maintenance claim and stopping a superseded build when its heartbeat is
/// lost.
pub fn auto_build_text_index_claimed<'a>(
    configs: &'a [TextIndexTableConfig],
    primary_keys: &'a [String],
    object_store_options: &'a HashMap<String, String>,
    partition_files: &'a HashMap<String, (Vec<String>, u64)>,
    all_active_files: Option<&'a [String]>,
    cdc_column: Option<&'a str>,
    catalog: &'a IndexCatalog<TextSplitEntry>,
    claim: TextMaintenanceClaim,
    cancelled: Option<Arc<AtomicBool>>,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(auto_build_text_index_impl(
        configs,
        primary_keys,
        object_store_options,
        partition_files,
        all_active_files,
        cdc_column,
        catalog,
        Some(claim),
        cancelled,
    ));
    future
}

async fn auto_build_text_index_impl(
    configs: &[TextIndexTableConfig],
    primary_keys: &[String],
    object_store_options: &HashMap<String, String>,
    partition_files: &HashMap<String, (Vec<String>, u64)>,
    all_active_files: Option<&[String]>,
    cdc_column: Option<&str>,
    catalog: &IndexCatalog<TextSplitEntry>,
    claim: Option<TextMaintenanceClaim>,
    cancelled: Option<Arc<AtomicBool>>,
) -> Result<usize> {
    if configs.is_empty() || partition_files.is_empty() {
        return Ok(0);
    }
    let Some(pk_column) = primary_keys.first() else {
        bail!("a text index requires a table with a primary key");
    };
    let Some(first_file) = partition_files
        .values()
        .find_map(|(files, _)| files.first())
    else {
        return Ok(0);
    };
    let store = store_for_files(first_file, object_store_options)?;
    let cdc_column = cdc_column.filter(|column| !column.trim().is_empty());
    let cdc_mode = cdc_column.is_some();

    let mut built = 0usize;
    for config in configs {
        let management = config.management.clone();
        let auto_rebuild = management.rebuild_mode.eq_ignore_ascii_case("auto");
        let config_for_build = config.to_text_index_config();
        // CDC shards may append delta splits: old versions are hidden by the
        // commit mutation chain, while fresh rows are indexed from raw CDC
        // delta events.  A full rebuild is still required for a fresh shard,
        // an analyzer or CDC-identity change, an unusable base proof, or when
        // drift/stale mutation history outweighs the live corpus and auto
        // compaction is enabled.  Files of each shard are also kept for that
        // rebuild decision.
        let shard_all_files = all_active_files.map(|files| {
            Arc::new(group_files_by_shard(files, IndexKind::Text, &config.column))
        });
        let context = Arc::new(ShardBuildContext {
            store: store.clone(),
            catalog: catalog.clone(),
            config: config.clone(),
            config_for_build,
            pk_column: pk_column.clone(),
            object_store_options: object_store_options.clone(),
            cdc_column: cdc_column.map(str::to_string),
            cdc_mode,
            auto_rebuild,
            management,
            shard_all_files,
            claim: claim.clone(),
            cancelled: cancelled.clone(),
        });
        let shards = group_shard_files(partition_files);
        let total_shards = shards.len();
        let jobs = text_shard_jobs(total_shards);
        let trace = text_maint_trace();
        let config_started = std::time::Instant::now();
        let built_before = built;
        if trace {
            eprintln!(
                "text_maint_trace config_begin column={} shards={total_shards} jobs={jobs} auto_rebuild={auto_rebuild} cdc_mode={cdc_mode} caller_thread={} epoch_ms={:.3}",
                config.column,
                thread_label(),
                unix_epoch_ms()
            );
        }
        let mut failures: Vec<String> = Vec::new();
        // A single shard (or an explicit serial diagnostic run) keeps the
        // original in-line path.  Multiple shards are independent prefixes
        // with their own commits and mutation chains, so they are built on
        // separate OS threads that enter `GLOBAL_RUNTIME`; see
        // `run_shard_builds_parallel` for why that runtime choice is required
        // by the shared metadata pool.
        if total_shards <= 1 || jobs <= 1 {
            for shard in shards {
                match build_text_shard_traced(
                    Arc::clone(&context),
                    shard.partition_desc,
                    shard.bucket,
                    shard.files,
                )
                .await
                {
                    Ok(count) => built += count,
                    Err(failure) => failures.push(failure),
                }
            }
        } else {
            let results =
                run_shard_builds_parallel(Arc::clone(&context), shards, jobs).await;
            for result in results {
                match result {
                    Ok(count) => built += count,
                    Err(failure) => failures.push(failure),
                }
            }
        }
        if trace {
            eprintln!(
                "text_maint_trace config_end column={} shards={total_shards} jobs={jobs} built={} failed={} wall_ms={:.3} epoch_ms={:.3}",
                config.column,
                built - built_before,
                failures.len(),
                config_started.elapsed().as_secs_f64() * 1000.0,
                unix_epoch_ms()
            );
        }
        if !failures.is_empty() {
            return Err(report!(
                "text index build failed for column '{}': {}",
                config.column,
                failures.join("; ")
            ));
        }
    }
    Ok(built)
}

/// Rebuild every text index shard of a table from scratch (all active data
/// files re-read into fresh splits), regardless of the configured
/// `rebuild_mode`/`max_delta_ratio`.
///
/// This is the manual compaction entry point: a shard that accumulated many
/// delta splits collapses into one, dropping superseded and deleted
/// documents.  Returns the number of rebuilt shards; fails loudly when any
/// shard of a configured column fails.
pub fn rebuild_text_index<'a>(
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
        rebuild_text_index_for_table(
            client,
            &table_info,
            primary_keys,
            object_store_options,
        )
        .await
    });
    future
}

/// [`rebuild_text_index`] for a table the caller already resolved.
pub fn rebuild_text_index_for_table<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    primary_keys: &'a [String],
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    rebuild_text_index_columns_for_table(
        client,
        table_info,
        primary_keys,
        None,
        object_store_options,
    )
}

/// Rebuild only the text indexes on `columns` (`None` means every declared
/// column).  `REINDEX INDEX` uses this to leave the table's other text
/// indexes untouched.
pub fn rebuild_text_index_columns_for_table<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    primary_keys: &'a [String],
    columns: Option<Vec<String>>,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> =
        Box::pin(rebuild_text_index_for_table_impl(
            client,
            table_info.table_id.clone(),
            primary_keys,
            columns.map(|columns| columns.into_iter().collect()),
            None,
            object_store_options,
            None,
            None,
        ));
    future
}

/// Rebuild one text target (`column` in `partition_desc`) from that
/// partition's current active files.  The async maintenance worker uses this
/// when the target's analyzer/schema identity changes and a delta catch-up
/// would mix configurations inside one shard.
pub fn rebuild_text_index_target_for_table<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    column: &'a str,
    partition_desc: &'a str,
    object_store_options: SecretMap,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(async move {
        let builder =
            crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
                std::sync::Arc::new(table_info.clone()),
                Default::default(),
                object_store_options,
            )
            .map_err(|report| {
                datafusion::error::DataFusionError::External(report.into_boxed_error())
            })?;
        let io_config = builder.build();
        let Some(pk_column) = io_config.primary_keys_slice().first().cloned() else {
            bail!("a text index requires a table with a primary key");
        };
        rebuild_text_index_for_table_impl(
            client,
            table_info.table_id.clone(),
            std::slice::from_ref(&pk_column),
            Some([column.to_string()].into_iter().collect()),
            Some(partition_desc.to_string()),
            io_config.object_store_options().clone(),
            None,
            None,
        )
        .await
    });
    future
}

/// Rebuild one text target while fencing publication with its maintenance
/// claim.  The manual entry point above intentionally takes no claim.
pub fn rebuild_text_index_target_for_table_with_claim<'a>(
    client: &'a lakesoul_metadata::MetaDataClient,
    table_info: &'a TableInfo,
    column: &'a str,
    partition_desc: &'a str,
    object_store_options: SecretMap,
    claim: TextMaintenanceClaim,
    cancelled: Option<Arc<AtomicBool>>,
) -> LocalBoxFuture<'a, Result<usize>> {
    let future: LocalBoxFuture<'a, Result<usize>> = Box::pin(async move {
        let builder =
            crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
                std::sync::Arc::new(table_info.clone()),
                Default::default(),
                object_store_options,
            )
            .map_err(|report| {
                datafusion::error::DataFusionError::External(report.into_boxed_error())
            })?;
        let io_config = builder.build();
        let Some(pk_column) = io_config.primary_keys_slice().first().cloned() else {
            bail!("a text index requires a table with a primary key");
        };
        rebuild_text_index_for_table_impl(
            client,
            table_info.table_id.clone(),
            std::slice::from_ref(&pk_column),
            Some([column.to_string()].into_iter().collect()),
            Some(partition_desc.to_string()),
            io_config.object_store_options().clone(),
            Some(claim),
            cancelled,
        )
        .await
    });
    future
}

async fn rebuild_text_index_for_table_impl(
    client: &lakesoul_metadata::MetaDataClient,
    table_id: String,
    primary_keys: &[String],
    columns: Option<BTreeSet<String>>,
    partition_desc: Option<String>,
    object_store_options: SecretMap,
    claim: Option<TextMaintenanceClaim>,
    cancelled: Option<Arc<AtomicBool>>,
) -> Result<usize> {
    let Some(table_info) = client.get_table_info_by_table_id(&table_id).await? else {
        bail!("table '{table_id}' not found");
    };
    let configs = parse_text_index_from_table_properties(&table_info.properties)?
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
    let Some(pk_column) = primary_keys.first() else {
        bail!("a text index requires a table with a primary key");
    };
    let all_active_files = match partition_desc.as_deref() {
        Some(partition_desc) => {
            let partitions = client.get_all_partition_info(&table_id).await?;
            let Some(partition) = partitions
                .iter()
                .find(|partition| partition.partition_desc == partition_desc)
            else {
                return Ok(0);
            };
            client.get_data_files_of_single_partition(partition).await?
        }
        None => client.get_data_files_by_table_id(&table_id).await?,
    };
    let Some(first_file) = all_active_files.first() else {
        return Ok(0);
    };
    let store = store_for_files(first_file, &object_store_options)?;
    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let cdc_column = cdc_column_from_table_properties(&table_info.properties);

    let mut rebuilt = 0usize;
    let mut failures: Vec<String> = Vec::new();
    for config in &configs {
        let mut shards: Vec<(String, Vec<String>)> =
            group_files_by_shard(&all_active_files, IndexKind::Text, &config.column)
                .into_iter()
                .collect();
        shards.sort_by(|a, b| a.0.cmp(&b.0));
        for (prefix, files) in shards {
            // An explicit rebuild claims the shard: clear a pending drop
            // tombstone before publishing a new generation.
            catalog.clear_dropped(&prefix).await?;
            let mut builder = lakesoul_io::text::builder::TextShardIndexBuilder::new(
                store.clone(),
                config.to_text_index_config(),
                files,
                pk_column.clone(),
                object_store_options.clone(),
                None,
            );
            if let Some(cdc) = cdc_column.as_deref() {
                builder = builder.with_cdc_column(cdc);
            }
            if let Some(cancelled) = &cancelled {
                builder = builder.with_cancellation(Arc::clone(cancelled));
            }
            let result = builder.build().await;
            match result {
                Ok(outcome) => {
                    let commit = if let Some(claim) = claim.as_ref() {
                        if outcome.new_splits.is_empty() {
                            Ok(false)
                        } else {
                            catalog
                                .commit_with_text_claim(
                                    &prefix,
                                    &outcome.header,
                                    &outcome.new_splits,
                                    CommitMode::Rebuild,
                                    claim,
                                )
                                .await
                                .map(|_| true)
                        }
                    } else if outcome.new_splits.is_empty() {
                        Ok(false)
                    } else {
                        catalog
                            .commit(
                                &prefix,
                                &outcome.header,
                                &outcome.new_splits,
                                CommitMode::Rebuild,
                            )
                            .await
                            .map(|_| true)
                    };
                    match commit {
                        Ok(true) => rebuilt += 1,
                        Ok(false) => {}
                        Err(error) => {
                            // A version conflict or a lost maintenance claim
                            // proves the publication transaction rolled back,
                            // so the freshly uploaded splits are unreferenced
                            // and safe to remove.  Other commit errors may be
                            // ambiguous (the commit could have landed before the
                            // reply was lost); keep the splits then.
                            let definite_failure = matches!(
                                error,
                                LakeSoulMetaDataError::IndexVersionConflict { .. }
                                    | LakeSoulMetaDataError::TextMaintenanceClaimLost
                            );
                            let error =
                                report!("failed to commit index at '{prefix}': {error}");
                            if definite_failure {
                                for split in &outcome.new_splits {
                                    let object = object_store::path::Path::from(format!(
                                        "{}/{}",
                                        prefix.trim_end_matches('/'),
                                        split.filename
                                    ));
                                    if let Err(cleanup_error) =
                                        store.delete(&object).await
                                    {
                                        warn!(
                                            index = %prefix,
                                            split = %split.filename,
                                            "failed to clean up unreferenced text split '{}': {cleanup_error}",
                                            split.filename
                                        );
                                    }
                                }
                            }
                            failures.push(format!("{prefix}: {error}"));
                        }
                    }
                }
                Err(error) => failures.push(format!("{prefix}: {error}")),
            }
        }
    }
    if !failures.is_empty() {
        return Err(report!(
            "text index rebuild failed for column(s): {}",
            failures.join("; ")
        ));
    }
    Ok(rebuilt)
}

// ---------------------------------------------------------------------------
// Dropping
// ---------------------------------------------------------------------------

/// Knobs for dropping one or more text indexes of a table.
#[derive(Debug, Clone)]
pub struct DropTextIndexOptions {
    /// Columns whose `text_index_columns` entry should be removed.
    pub columns: Vec<String>,
    /// Delete the `_text_index/...` objects as well as the control plane.
    pub purge_files: bool,
    /// Protection period before deleting index objects.  The control plane
    /// and caches are invalidated immediately; objects are kept this long so
    /// readers that already resolved the old commit can finish.
    pub grace: Duration,
}

impl Default for DropTextIndexOptions {
    fn default() -> Self {
        Self {
            columns: Vec::new(),
            purge_files: true,
            grace: Duration::ZERO,
        }
    }
}

/// Result of [`drop_text_index_for_table`].
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct DropTextIndexReport {
    pub table_name: String,
    pub namespace: String,
    pub columns: Vec<String>,
    pub shards_dropped: usize,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    pub declaration_removed: bool,
}

/// Drop text indexes for a table the caller already resolved.
///
/// This is the counterpart of
/// [`crate::vector_index::drop_vector_index_for_table`]: it removes the
/// declaration entries, tombstones every shard of the dropped columns,
/// deletes the control plane and (optionally) the index objects.  The
/// tombstone is kept after the drop, like the vector drop, so a writer that
/// still carries the old table properties cannot recreate a shard.
pub async fn drop_text_index_for_table(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    object_store_options: &HashMap<String, String>,
    options: DropTextIndexOptions,
) -> Result<DropTextIndexReport> {
    let Some(table_info) = client
        .get_table_info_by_table_id(&table_info.table_id)
        .await?
    else {
        bail!("table '{}' not found", table_info.table_id);
    };
    let configured: BTreeSet<String> =
        parse_text_index_from_table_properties(&table_info.properties)?
            .into_iter()
            .map(|config| config.column)
            .collect();
    if options.columns.is_empty() {
        bail!("at least one column is required to drop a text index");
    }
    let missing: Vec<&String> = options
        .columns
        .iter()
        .filter(|column| !configured.contains(*column))
        .collect();
    if !missing.is_empty() {
        bail!(
            "column(s) {} are not text-indexed",
            missing
                .iter()
                .map(|column| format!("'{column}'"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let column_set: BTreeSet<String> = options.columns.iter().cloned().collect();
    let mut report = DropTextIndexReport {
        table_name: table_info.table_name.clone(),
        namespace: table_info.table_namespace.clone(),
        columns: options.columns.clone(),
        ..Default::default()
    };

    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let mut shards = Vec::new();
    for prefix in catalog.list_shards_under(&table_info.table_path).await? {
        let Some(column) = text_index_column(&prefix) else {
            continue;
        };
        if column_set.contains(column) {
            shards.push(prefix);
        }
    }
    report.shards_dropped = shards.len();

    let store = if shards.is_empty() || !options.purge_files {
        None
    } else {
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
        Some(store_for_files(&table_info.table_path, &store_options)?)
    };

    // Phase 1: block new readers and builds before touching the declaration.
    for prefix in &shards {
        catalog.mark_dropped(prefix, "drop_text_index").await?;
    }
    // Phase 2: remove the declarations.  If this fails, roll the tombstones
    // back so the index remains usable.
    match remove_text_declarations(client, &table_info, &column_set).await {
        Ok(removed) => report.declaration_removed = removed,
        Err(error) => {
            for prefix in &shards {
                let _ = catalog.clear_dropped(prefix).await;
            }
            return Err(error);
        }
    }
    crate::catalog::metadata_cache::invalidate_table(
        &table_info.table_namespace,
        &table_info.table_name,
    );

    // Phase 3: control plane and process-local caches.
    for prefix in &shards {
        catalog.delete_shard(prefix).await?;
        lakesoul_io::index::cache::invalidate(IndexKind::Text, prefix).await;
    }

    if let Some(store) = store {
        if !options.grace.is_zero() {
            tokio::time::sleep(options.grace).await;
        }
        for prefix in &shards {
            let (objects, bytes) =
                crate::index::gc::delete_dropped_prefix_objects(&store, &catalog, prefix)
                    .await?;
            report.objects_deleted = report.objects_deleted.saturating_add(objects);
            report.bytes_deleted = report.bytes_deleted.saturating_add(bytes);
        }
    }
    Ok(report)
}

fn properties_without_text_columns(
    properties: &str,
    columns: &BTreeSet<String>,
) -> Result<Option<String>> {
    let mut properties: serde_json::Value = if properties.trim().is_empty() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        serde_json::from_str(properties)?
    };
    let Some(object) = properties.as_object_mut() else {
        bail!("table properties are not a JSON object")
    };
    let Some(raw) = object.get(TEXT_INDEX_COLUMNS_KEY) else {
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
        object.remove(TEXT_INDEX_COLUMNS_KEY);
    } else {
        object.insert(
            TEXT_INDEX_COLUMNS_KEY.to_string(),
            serde_json::Value::String(serde_json::to_string(&configs)?),
        );
    }
    Ok(Some(serde_json::to_string(&properties)?))
}

async fn remove_text_declarations(
    client: &lakesoul_metadata::MetaDataClient,
    table_info: &TableInfo,
    columns: &BTreeSet<String>,
) -> Result<bool> {
    let table_id = table_info.table_id.clone();
    let mut expected = table_info.properties.clone();
    for _ in 0..3 {
        let Some(properties) = properties_without_text_columns(&expected, columns)?
        else {
            return Ok(false);
        };
        if client
            .update_table_properties_if_unchanged(&table_id, &expected, &properties)
            .await?
        {
            return Ok(true);
        }
        expected = client
            .get_table_info_by_table_id(&table_id)
            .await?
            .ok_or_else(|| {
                report!("table '{table_id}' disappeared while dropping text index")
            })?
            .properties;
    }
    bail!(
        "table '{table_id}' properties kept changing while dropping the text \
         index; retry"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mutation_chain_checkpoints_after_record_limit() {
        use object_store::memory::InMemory;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = "idx/body/-5/0";
        let mut head: Option<String> = None;
        let mut records = 0u32;
        let mut chain_after_32 = None;
        for revision in 2..=33 {
            let (next_head, next_records) = write_text_mutation(
                &store,
                prefix,
                1,
                head.as_deref(),
                records,
                1,
                revision,
                &[revision],
            )
            .await
            .unwrap();
            assert_eq!(next_records, records + 1, "each delta adds one record");
            head = next_head;
            records = next_records;
            if revision == 33 {
                chain_after_32 = head.clone();
            }
        }
        assert_eq!(records, 32);
        // At the limit the chain still loads as deltas.
        let istore = IndexStore::new(store.clone(), prefix.to_string());
        let state = load_state(&istore, chain_after_32.as_deref(), 32, 33)
            .await
            .unwrap();
        assert_eq!(state.entry_count(), 32);
        assert_eq!(state.latest_revision(&text_mutation_key(2)), Some(2));
        assert_eq!(state.latest_revision(&text_mutation_key(33)), Some(33));

        // The next mutation folds the chain into one checkpoint record.
        let (checkpoint_head, checkpoint_records) = write_text_mutation(
            &store,
            prefix,
            1,
            head.as_deref(),
            records,
            1,
            34,
            &[34],
        )
        .await
        .unwrap();
        assert_eq!(checkpoint_records, 1, "checkpoint resets the record count");
        assert_ne!(checkpoint_head, head);
        let state = load_state(&istore, checkpoint_head.as_deref(), 1, 34)
            .await
            .unwrap();
        assert_eq!(state.entry_count(), 33);
        assert_eq!(state.latest_revision(&text_mutation_key(2)), Some(2));
        assert_eq!(state.latest_revision(&text_mutation_key(34)), Some(34));

        // A delta may build on top of the checkpoint.
        let (tail_head, tail_records) = write_text_mutation(
            &store,
            prefix,
            1,
            checkpoint_head.as_deref(),
            1,
            1,
            35,
            &[34],
        )
        .await
        .unwrap();
        assert_eq!(tail_records, 2);
        let state = load_state(&istore, tail_head.as_deref(), 2, 35)
            .await
            .unwrap();
        assert_eq!(state.entry_count(), 33);
        assert_eq!(
            state.latest_revision(&text_mutation_key(34)),
            Some(35),
            "a later delta must supersede the checkpoint revision"
        );

        // An empty delta inherits the chain unchanged.
        let (empty_head, empty_records) = write_text_mutation(
            &store,
            prefix,
            1,
            tail_head.as_deref(),
            tail_records,
            1,
            36,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(empty_head, tail_head);
        assert_eq!(empty_records, tail_records);
    }

    fn schema() -> arrow::datatypes::Schema {
        use arrow::datatypes::{DataType, Field};
        arrow::datatypes::Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("body", DataType::Utf8, true),
        ])
    }

    #[test]
    fn redeclaring_keeps_the_postgres_index_name() {
        let properties = r#"{"text_index_columns":"[{\"column\":\"body\",\"name\":\"docs_body_idx\"}]"}"#;
        let config = TextIndexTableConfig {
            column: "body".to_string(),
            name: None,
            params: TextIndexParams::default(),
            management: crate::index::IndexManagementConfig::default(),
        };
        let updated = properties_with_text_configs(properties, &[config]).unwrap();
        assert!(
            updated.contains("docs_body_idx"),
            "the name must survive a re-declaration: {updated}"
        );
    }

    #[test]
    fn parses_default_tokenizer() {
        let configs = parse_text_index_columns(Some(r#"[{"column":"body"}]"#)).unwrap();
        assert_eq!(configs[0].params.tokenizer, "jieba");
        assert!(configs[0].params.with_positions);
        validate_text_index_configs(&configs, &schema(), &["id".to_string()]).unwrap();
    }

    #[test]
    fn text_index_column_follows_partition_and_compaction_layouts() {
        assert_eq!(
            text_index_column("/warehouse/t/_text_index/body/-5/0"),
            Some("body")
        );
        assert_eq!(
            text_index_column("/warehouse/t/dt=2026-01-01/_text_index/body/-5/0"),
            Some("body")
        );
        assert_eq!(
            text_index_column(
                "/warehouse/t/a=1/b=2/compactdir0001/_text_index/body/-5/0"
            ),
            Some("body")
        );
        assert_eq!(text_index_column("/warehouse/t/body/-5/0"), None);
        assert_eq!(text_index_column("/warehouse/t/_text_index/"), None);
    }

    #[test]
    fn rejects_unknown_tokenizer_and_bad_pk() {
        let configs = parse_text_index_columns(Some(
            r#"[{"column":"body","tokenizer":"does-not-exist"}]"#,
        ))
        .unwrap();
        let error = validate_text_index_configs(&configs, &schema(), &["id".to_string()])
            .unwrap_err();
        assert!(error.to_string().contains("tokenizer"), "{error}");

        let configs = parse_text_index_columns(Some(r#"[{"column":"body"}]"#)).unwrap();
        assert!(
            validate_text_index_configs(&configs, &schema(), &[]).is_err(),
            "a text index requires a primary key"
        );
    }

    #[test]
    fn shard_job_default_is_bounded_by_shards_and_cpu() {
        assert_eq!(text_shard_jobs(0), 1);
        assert_eq!(text_shard_jobs(1), 1);
        if std::env::var_os(ENV_TEXT_MAINT_JOBS).is_none() {
            assert_eq!(text_shard_jobs(2), 2);
            assert_eq!(text_shard_jobs(4), DEFAULT_TEXT_MAINT_JOBS_SMALL);
            assert_eq!(text_shard_jobs(8), DEFAULT_TEXT_MAINT_JOBS);
        }
        for shards in [2usize, 4, 8, 16, 32] {
            let jobs = text_shard_jobs(shards);
            assert!(
                (1..=shards).contains(&jobs),
                "jobs={jobs} must stay within 1..={shards}"
            );
            if std::env::var_os(ENV_TEXT_MAINT_JOBS).is_none() {
                assert_eq!(
                    jobs,
                    default_text_maint_jobs(shards).min(shards),
                    "unconfigured jobs must follow the RSS-bounded default"
                );
            }
        }
    }

    #[test]
    fn panic_payload_message_extracts_static_and_owned_strings() {
        let payload =
            std::panic::catch_unwind(|| panic!("static shard panic")).unwrap_err();
        assert_eq!(
            panic_payload_message(payload.as_ref()),
            "static shard panic"
        );

        let owned = String::from("owned shard panic");
        let payload = std::panic::catch_unwind(move || panic!("{}", owned)).unwrap_err();
        assert_eq!(panic_payload_message(payload.as_ref()), "owned shard panic");
    }
}
