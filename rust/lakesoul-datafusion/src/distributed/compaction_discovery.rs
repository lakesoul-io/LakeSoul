// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Read-only compaction discovery against the three independently replicated metadata tables.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use datafusion::common::{
    DataFusionError, Result, ScalarValue, TableReference, scalar::ScalarStructBuilder,
};
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::*;
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata_proto::entity::{self, CommitOp, PartitionInfo, TableInfo};
use serde::Deserialize;
use tracing::warn;
use uuid::Uuid;

use super::compaction::CompactionFile;
use super::compaction_coordinator::{CompactionCoordinator, LoadedSnapshot};

pub const DEFAULT_MIRROR_NAMESPACE: &str = "lakesoul_meta";

pub struct DiscoveryConfig {
    /// Namespace (PostgreSQL database in the destination endpoint) holding the
    /// three replicated metadata tables.
    pub mirror_namespace: String,
    pub excluded_namespaces: BTreeSet<String>,
    pub excluded_tables: BTreeSet<(String, String)>,
    /// Also discover the mirror tables themselves. Required when the mirror
    /// lives in the shared metadata database and its own metadata must be
    /// compacted to keep discovery cheap.
    pub include_mirror_namespace: bool,
    /// Maintain the expanded discovery tables (heads/refs/ops/ready/active)
    /// as IVM views and read candidates from them instead of replaying the
    /// mirror JSON per tick. Requires the `ivm` feature; any refresh or scan
    /// failure falls back to the plain-SQL scan, then to per-partition
    /// discovery.
    pub ivm_enabled: bool,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            mirror_namespace: DEFAULT_MIRROR_NAMESPACE.to_string(),
            excluded_namespaces: BTreeSet::new(),
            excluded_tables: BTreeSet::new(),
            include_mirror_namespace: false,
            ivm_enabled: false,
        }
    }
}

#[derive(Debug)]
pub enum SnapshotLoad {
    Ready(Box<LoadedSnapshot>),
    NotReady {
        table_info_missing: bool,
        missing_commits: Vec<Uuid>,
        uncommitted_commits: Vec<Uuid>,
    },
}

fn invalid(msg: impl ToString) -> DataFusionError {
    DataFusionError::Execution(msg.to_string())
}

/// The namespace is interpolated into the discovery SQL, so keep it to a
/// simple, unquoted identifier shape.
pub(super) fn valid_mirror_namespace(namespace: &str) -> bool {
    let mut characters = namespace.chars();
    matches!(characters.next(), Some(c) if c == '_' || c.is_ascii_alphabetic())
        && characters.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

#[derive(Deserialize)]
struct FileOp {
    path: String,
    file_op: String,
    size: Option<i64>,
    file_exist_cols: Option<String>,
}

fn op_fields() -> Vec<Field> {
    use DataType::*;
    [
        ("op_pos", Int64),
        ("path", Utf8),
        ("file_op", Utf8),
        ("size", Int64),
        ("file_exist_cols", Utf8),
    ]
    .into_iter()
    .map(|(name, ty)| Field::new(name, ty, true))
    .collect()
}

fn decode_ops(json: &str) -> Result<Vec<ScalarValue>> {
    let ops: Vec<FileOp> = serde_json::from_str(json).map_err(invalid)?;
    let fields = op_fields();
    ops.into_iter()
        .enumerate()
        .map(|(pos, op)| {
            if !matches!(op.file_op.as_str(), "add" | "del") || op.path.is_empty() {
                return Err(invalid(format!(
                    "invalid mirrored file operation at position {pos}"
                )));
            }
            if op.file_op == "add" && op.size.is_none_or(|size| size < 0) {
                return Err(invalid(format!("invalid add size for {}", op.path)));
            }
            let values = [
                ScalarValue::Int64(Some(pos as i64)),
                op.path.into(),
                op.file_op.into(),
                ScalarValue::Int64(op.size),
                ScalarValue::Utf8(op.file_exist_cols),
            ];
            fields
                .iter()
                .zip(values)
                .fold(ScalarStructBuilder::new(), |builder, (field, value)| {
                    builder.with_scalar(field.clone(), value)
                })
                .build()
        })
        .collect()
}

fn decode_ids(json: &str) -> Result<Vec<ScalarValue>> {
    let ids: Vec<String> = serde_json::from_str(json).map_err(invalid)?;
    ids.into_iter()
        .map(|id| {
            Uuid::parse_str(&id)
                .map(|id| id.to_string().into())
                .map_err(invalid)
        })
        .collect()
}

fn ref_fields() -> Vec<Field> {
    vec![
        Field::new("commit_pos", DataType::Int64, true),
        Field::new("commit_id", DataType::Utf8, true),
    ]
}

/// Snapshot expansion with positions: `[{"commit_pos":0,"commit_id":…}, …]` in
/// snapshot array order. Replay order is snapshot position, and DataFusion's
/// `UNNEST` has no `WITH ORDINALITY`, so the position travels in the element.
fn decode_refs(json: &str) -> Result<Vec<ScalarValue>> {
    let ids: Vec<String> = serde_json::from_str(json).map_err(invalid)?;
    let fields = ref_fields();
    ids.into_iter()
        .enumerate()
        .map(|(pos, id)| {
            let id = Uuid::parse_str(&id).map_err(invalid)?.to_string();
            let values = [ScalarValue::Int64(Some(pos as i64)), id.into()];
            fields
                .iter()
                .zip(values)
                .fold(ScalarStructBuilder::new(), |builder, (field, value)| {
                    builder.with_scalar(field.clone(), value)
                })
                .build()
        })
        .collect()
}

pub(super) fn register_mirror_functions(ctx: &SessionContext) {
    type Decode = fn(&str) -> Result<Vec<ScalarValue>>;
    for (name, item, decode) in [
        ("mirror_snapshot", DataType::Utf8, decode_ids as Decode),
        (
            "mirror_file_ops",
            DataType::Struct(op_fields().into()),
            decode_ops as Decode,
        ),
        (
            "mirror_snapshot_refs",
            DataType::Struct(ref_fields().into()),
            decode_refs as Decode,
        ),
    ] {
        let ty = DataType::new_list(item.clone(), true);
        ctx.register_udf(create_udf(
            name,
            vec![DataType::Utf8],
            ty.clone(),
            Volatility::Immutable,
            Arc::new(move |args| {
                let input = args[0].clone().into_array_of_size(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    ColumnarValue::Scalar(_) => 1,
                })?;
                let strings = input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| invalid("expected mirror JSON text"))?;
                let mut lists = Vec::with_capacity(strings.len());
                for json in strings.iter() {
                    let values =
                        decode(json.ok_or_else(|| invalid("NULL mirror JSON array"))?)?;
                    lists.push(ScalarValue::List(ScalarValue::new_list_nullable(
                        &values, &item,
                    )));
                }
                match &args[0] {
                    ColumnarValue::Scalar(_) => {
                        Ok(ColumnarValue::Scalar(lists.remove(0)))
                    }
                    _ if lists.is_empty() => {
                        Ok(ColumnarValue::Array(arrow::array::new_empty_array(&ty)))
                    }
                    _ => Ok(ColumnarValue::Array(ScalarValue::iter_to_array(lists)?)),
                }
            }),
        ));
    }
}

pub(super) struct Row<'a>(pub(super) &'a RecordBatch, pub(super) usize);
impl Row<'_> {
    pub(super) fn value(&self, name: &str) -> Result<ScalarValue> {
        let col = self
            .0
            .column_by_name(name)
            .ok_or_else(|| invalid(format!("missing mirror column {name}")))?;
        ScalarValue::try_from_array(col, self.1)
    }
    pub(super) fn text(&self, name: &str) -> Result<String> {
        match self.value(name)? {
            ScalarValue::Utf8(s)
            | ScalarValue::Utf8View(s)
            | ScalarValue::LargeUtf8(s) => Ok(s.unwrap_or_default()),
            other => Err(invalid(format!("expected text for {name}, got {other:?}"))),
        }
    }
    pub(super) fn i64(&self, name: &str) -> Result<i64> {
        i64::try_from(self.value(name)?)
    }
}

/// Only the directory immediately under the table root identifies a compaction level.
fn file_level(root: &str, path: &str) -> Result<u32> {
    let relative = path
        .strip_prefix(root.trim_end_matches('/'))
        .and_then(|tail| tail.strip_prefix('/'))
        .filter(|tail| !tail.is_empty() && !tail.starts_with('/'))
        .ok_or_else(|| invalid(format!("file {path} outside table root {root}")))?;
    let Some((directory, _)) = relative.split_once('/') else {
        return Ok(0);
    };
    match directory.strip_prefix("compactdir") {
        Some(digits)
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) =>
        {
            digits.parse().map_err(invalid)
        }
        _ => Ok(0),
    }
}

fn bucket_count(table: &TableInfo) -> Result<Option<usize>> {
    let properties: serde_json::Value =
        serde_json::from_str(&table.properties).map_err(invalid)?;
    let count = match properties.get("hashBucketNum") {
        Some(serde_json::Value::String(value)) => {
            value.parse::<i64>().map_err(invalid)?
        }
        Some(value) => value
            .as_i64()
            .ok_or_else(|| invalid("invalid hashBucketNum"))?,
        None => return Ok(None),
    };
    match count {
        -1 => Ok(None),
        n if n > 0 => Ok(Some(usize::try_from(n).map_err(invalid)?)),
        _ => Err(invalid(format!("invalid hashBucketNum {count}"))),
    }
}

pub(super) fn snapshot_ids(value: ScalarValue) -> Result<Vec<entity::Uuid>> {
    let ScalarValue::List(ids) = value else {
        return Err(invalid("expected UUID list"));
    };
    let values = ids.value(0);
    let strings = values
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| invalid("expected UUID strings"))?;
    strings
        .iter()
        .map(|s| {
            let (high, low) =
                Uuid::parse_str(s.ok_or_else(|| invalid("NULL snapshot ID"))?)
                    .map_err(invalid)?
                    .as_u64_pair();
            Ok(entity::Uuid { high, low })
        })
        .collect()
}

fn table_info_from_row(row: &Row, domain_column: &str) -> Result<TableInfo> {
    Ok(TableInfo {
        table_id: row.text("table_id")?,
        table_namespace: row.text("table_namespace")?,
        table_name: row.text("table_name")?,
        table_path: row.text("table_path")?,
        table_schema: row.text("table_schema")?,
        table_schema_arrow_ipc: match row.value("table_schema_arrow_ipc")? {
            ScalarValue::Binary(v)
            | ScalarValue::BinaryView(v)
            | ScalarValue::LargeBinary(v) => v.unwrap_or_default(),
            _ => return Err(invalid("expected binary Arrow schema")),
        },
        table_schema_arrow_ipc_json_hash: row.text("table_schema_arrow_ipc_json_hash")?,
        properties: row.text("properties")?,
        partitions: row.text("partitions")?,
        domain: row.text(domain_column)?,
        creator: row.text("creator")?,
        pg_schema: String::new(),
    })
}

pub(super) fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Refresh/backstop sessions for IVM discovery: each `create` builds a
/// fresh plain session with the mirror UDFs registered and every discovery
/// table provided, so fallback planning and per-refresh registrations
/// never collide with the coordinator's executor session.
#[cfg(feature = "ivm")]
pub(super) type DiscoveryRegistrations = std::sync::Arc<
    std::sync::Mutex<Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>>,
>;

#[cfg(feature = "ivm")]
pub(super) struct DiscoverySessionFactory {
    config: SessionConfig,
    namespace: String,
    registrations: DiscoveryRegistrations,
}

#[cfg(feature = "ivm")]
impl DiscoverySessionFactory {
    pub(super) fn new(
        config: SessionConfig,
        namespace: String,
        registrations: DiscoveryRegistrations,
    ) -> Self {
        Self {
            config,
            namespace,
            registrations,
        }
    }
}

#[cfg(feature = "ivm")]
impl lakesoul_ivm::config::IvmSessionFactory for DiscoverySessionFactory {
    fn create(&self) -> lakesoul_ivm::Result<SessionContext> {
        use datafusion::catalog::CatalogProvider;
        let context = SessionContext::new_with_config(self.config.clone());
        register_mirror_functions(&context);
        let catalog = Arc::new(datafusion::catalog::memory::MemoryCatalogProvider::new());
        for schema in ["public", self.namespace.as_str()] {
            catalog
                .register_schema(
                    schema,
                    Arc::new(datafusion::catalog::memory::MemorySchemaProvider::new()),
                )
                .map_err(|error| {
                    rootcause::report!("create discovery schema: {error}")
                })?;
        }
        context.register_catalog("datafusion", catalog);
        for (name, provider) in self.registrations.lock().unwrap().iter() {
            context
                .register_table(name.as_str(), provider.clone())
                .map_err(|error| {
                    rootcause::report!("register discovery table {name}: {error}")
                })?;
        }
        Ok(lakesoul_ivm::install_keyed_lookup_planner(context))
    }
}

impl CompactionCoordinator {
    fn mirror_namespace(&self) -> Result<&str> {
        let namespace = self.config.mirror_namespace.as_str();
        if !valid_mirror_namespace(namespace) {
            return Err(invalid(format!("invalid mirror namespace {namespace:?}")));
        }
        Ok(namespace)
    }

    fn mirror_table(&self, table: &str) -> Result<TableReference> {
        Ok(TableReference::partial(self.mirror_namespace()?, table))
    }

    pub async fn scan_candidates(&self) -> Result<Vec<PartitionInfo>> {
        let mirror_namespace = self.mirror_namespace()?.to_owned();
        let mirror_namespace_sql = format!("\"{mirror_namespace}\"");
        let mut df = self.metadata_session.sql(&format!(
            "SELECT h.*, t.table_namespace, t.table_name FROM
             (SELECT p.*, row_number() OVER (PARTITION BY table_id, partition_desc ORDER BY version DESC) AS r
              FROM {mirror_namespace_sql}.partition_info p) h
             LEFT JOIN {mirror_namespace_sql}.table_info t ON t.table_id=h.table_id
             WHERE h.r=1"
        )).await?;
        let ns = col("table_namespace");
        if !self.config.include_mirror_namespace {
            df = df.filter(
                ns.clone()
                    .is_null()
                    .or(ns.clone().not_eq(lit(mirror_namespace))),
            )?;
        }
        let name = col("table_name");
        for excluded in &self.config.excluded_namespaces {
            df = df.filter(
                ns.clone()
                    .is_null()
                    .or(ns.clone().not_eq(lit(excluded.clone()))),
            )?;
        }
        for (schema, table) in &self.config.excluded_tables {
            df = df.filter(
                ns.clone()
                    .is_null()
                    .or(name.clone().is_null())
                    .or(ns.clone().not_eq(lit(schema.clone())))
                    .or(name.clone().not_eq(lit(table.clone()))),
            )?;
        }
        let df = df.with_column(
            "ids",
            datafusion::logical_expr::registry::FunctionRegistry::udf(
                self.metadata_session.as_ref(),
                "mirror_snapshot",
            )?
            .call(vec![col("snapshot")]),
        )?;
        let mut partitions = Vec::new();
        for batch in df.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let snapshot = snapshot_ids(row.value("ids")?)?;
                partitions.push(PartitionInfo {
                    table_id: row.text("table_id")?,
                    partition_desc: row.text("partition_desc")?,
                    version: i32::try_from(row.value("version")?)?,
                    snapshot,
                    commit_op: CommitOp::from_str_name(&row.text("commit_op")?)
                        .ok_or_else(|| invalid("invalid commit_op"))?
                        as i32,
                    timestamp: row.i64("timestamp")?,
                    expression: row.text("expression")?,
                    domain: row.text("domain")?,
                    pinned: bool::try_from(row.value("pinned")?)?,
                });
            }
        }
        Ok(partitions)
    }

    pub async fn load_snapshot(&self, partition: &PartitionInfo) -> Result<SnapshotLoad> {
        let ctx = &self.metadata_session;
        let mut table = None;
        for batch in ctx
            .table(self.mirror_table("table_info")?)
            .await?
            .filter(col("table_id").eq(lit(partition.table_id.clone())))?
            .collect()
            .await?
        {
            for i in 0..batch.num_rows() {
                if table.is_some() {
                    return Err(invalid("duplicate mirrored table_id"));
                }
                let r = Row(&batch, i);
                table = Some(table_info_from_row(&r, "domain")?);
            }
        }
        let mut seen = HashSet::with_capacity(partition.snapshot.len());
        let mut ids = Vec::with_capacity(partition.snapshot.len());
        for entry in &partition.snapshot {
            let id = Uuid::from_u64_pair(entry.high, entry.low);
            if !seen.insert(id) {
                return Err(invalid(format!(
                    "duplicate snapshot commit {id} in {} partition {} version {}",
                    partition.table_id, partition.partition_desc, partition.version
                )));
            }
            ids.push(id.to_string());
        }
        // Expose the referenced IDs as a scan predicate as well as a join key.
        // The ordered left side below still accounts for missing mirror rows.
        let referenced = if ids.is_empty() {
            lit(false)
        } else {
            col("commit_id").in_list(ids.iter().cloned().map(lit).collect(), false)
        };
        let refs = ctx.read_batch(RecordBatch::try_from_iter([
            ("ref_id", Arc::new(StringArray::from(ids)) as ArrayRef),
            (
                "commit_pos",
                Arc::new(Int64Array::from_iter_values(
                    0..partition.snapshot.len() as i64,
                )) as ArrayRef,
            ),
        ])?)?;
        let commits =
            ctx.table(self.mirror_table("data_commit_info")?)
                .await?
                .filter(col("table_id").eq(lit(partition.table_id.clone())).and(
                    col("partition_desc").eq(lit(partition.partition_desc.clone())),
                ))?
                .filter(referenced)?
                .select_columns(&["commit_id", "committed", "timestamp", "file_ops"])?;
        let joined =
            refs.join(commits, JoinType::Left, &["ref_id"], &["commit_id"], None)?;
        let schema = Arc::new(joined.schema().as_arrow().clone());
        let batches = joined.collect().await?;
        let mut missing = Vec::new();
        let mut uncommitted = Vec::new();
        let mut positions = BTreeSet::new();
        for batch in &batches {
            for i in 0..batch.num_rows() {
                let r = Row(batch, i);
                if !positions.insert(r.i64("commit_pos")?) {
                    return Err(invalid("duplicate mirrored commit row"));
                }
                if r.value("commit_id")?.is_null() {
                    missing.push(Uuid::parse_str(&r.text("ref_id")?).map_err(invalid)?);
                } else if r.value("committed")? != ScalarValue::Boolean(Some(true)) {
                    uncommitted
                        .push(Uuid::parse_str(&r.text("ref_id")?).map_err(invalid)?);
                }
            }
        }
        let table_info_missing = table.is_none();
        if table_info_missing || !missing.is_empty() || !uncommitted.is_empty() {
            return Ok(SnapshotLoad::NotReady {
                table_info_missing,
                missing_commits: missing,
                uncommitted_commits: uncommitted,
            });
        }
        let table = table.ok_or_else(|| invalid("missing validated table_info"))?;
        let buckets = bucket_count(&table)?;
        // Bind exactly the rows validated above. Concurrent loads have separate catalogs.
        let replay = SessionContext::new();
        register_mirror_functions(&replay);
        replay.register_table(
            "snapshot_commits",
            Arc::new(datafusion::datasource::MemTable::try_new(
                schema,
                vec![batches],
            )?),
        )?;
        let df=replay.sql("WITH expanded AS (
            SELECT commit_pos, timestamp, unnest(mirror_file_ops(file_ops)) AS op FROM snapshot_commits
        ), ops AS (
            SELECT commit_pos, timestamp, op.op_pos AS op_pos, op.path AS path,
                   op.file_op AS file_op, op.size AS size, op.file_exist_cols AS file_exist_cols FROM expanded
        ), replayed AS (
            SELECT *, sum(CASE WHEN file_op='del' THEN 1 ELSE 0 END) OVER (PARTITION BY path ORDER BY commit_pos, op_pos
                ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS later_deletes FROM ops
        ) SELECT * FROM replayed WHERE file_op='add' AND later_deletes=0 ORDER BY commit_pos, op_pos").await?;
        let mut active_files = Vec::new();
        for batch in df.collect().await? {
            for i in 0..batch.num_rows() {
                let r = Row(&batch, i);
                let path = r.text("path")?;
                let level = file_level(&table.table_path, &path)?;
                let filename = path.rsplit('/').next().unwrap_or_default();
                let bucket_id =
                    DataFileInfo::parse_bucket_id(filename).filter(|id| *id >= 0);
                if let Some(count) = buckets
                    && bucket_id.is_none_or(|id| id as usize >= count)
                {
                    return Err(invalid(format!(
                        "invalid compaction bucket for {path} (table {})",
                        table.table_id
                    )));
                }
                active_files.push(CompactionFile {
                    level,
                    file: DataFileInfo {
                        bucket_id,
                        path,
                        file_op: "add".into(),
                        size: r.i64("size")?,
                        file_exist_cols: r.text("file_exist_cols")?,
                        modification_time: r.i64("timestamp")?,
                        partition_desc: partition.partition_desc.clone(),
                    },
                });
            }
        }
        // Preserve every surviving add, including repeated paths, as in Spark replay.
        active_files.sort_by_key(|file| Reverse(file.level));
        Ok(SnapshotLoad::Ready(Box::new(
            LoadedSnapshot::from_discovery(table, partition.clone(), active_files),
        )))
    }

    /// All ready head partitions' active files in one SQL pass over the
    /// mirror (see COMPACTION_DISCOVERY_PLAN.md). Partitions that are not
    /// ready — missing/uncommitted snapshot commits, duplicate snapshot ids
    /// or mirror commit rows, missing `table_info` — and ready partitions
    /// with no active files produce no snapshot. Level/bucket derivation and
    /// its validation stay in Rust with `load_snapshot`'s semantics; a
    /// partition failing them is skipped (counted), not fatal to the scan.
    pub async fn scan_active_snapshots(&self) -> Result<Vec<LoadedSnapshot>> {
        let mirror_namespace = self.mirror_namespace()?.to_owned();
        let ns = format!("\"{mirror_namespace}\"");
        let mut excludes = Vec::new();
        if !self.config.include_mirror_namespace {
            excludes.push(format!(
                "(t.table_namespace IS NULL OR t.table_namespace <> {})",
                sql_string(&mirror_namespace)
            ));
        }
        for excluded in &self.config.excluded_namespaces {
            excludes.push(format!(
                "(t.table_namespace IS NULL OR t.table_namespace <> {})",
                sql_string(excluded)
            ));
        }
        for (schema, table) in &self.config.excluded_tables {
            excludes.push(format!(
                "(t.table_namespace IS NULL OR t.table_name IS NULL \
                 OR t.table_namespace <> {} OR t.table_name <> {})",
                sql_string(schema),
                sql_string(table)
            ));
        }
        let exclude_sql = if excludes.is_empty() {
            String::new()
        } else {
            format!(" AND {}", excludes.join(" AND "))
        };
        let sql = format!(
            "WITH heads AS (
               SELECT h.table_id, h.partition_desc, h.version, h.commit_op,
                      h.timestamp, h.snapshot, h.expression, h.domain, h.pinned,
                      t.table_namespace, t.table_name, t.table_path, t.table_schema,
                      t.properties, t.partitions, t.domain AS table_domain,
                      t.creator, t.table_schema_arrow_ipc,
                      t.table_schema_arrow_ipc_json_hash,
                      (t.table_id IS NULL) AS table_missing
               FROM (SELECT p.*, row_number() OVER (PARTITION BY table_id, partition_desc ORDER BY version DESC) AS r
                     FROM {ns}.partition_info p) h
               LEFT JOIN {ns}.table_info t ON t.table_id = h.table_id
               WHERE h.r = 1{exclude_sql}
             ), refs_raw AS (
               SELECT h.*, unnest(mirror_snapshot_refs(h.snapshot)) AS sref FROM heads h
             ), refs AS (
               SELECT *, sref.commit_pos AS commit_pos, sref.commit_id AS commit_id FROM refs_raw
             ), joined AS (
               SELECT r.table_id, r.partition_desc, r.version, r.commit_op, r.timestamp,
                      r.snapshot, r.expression, r.domain, r.pinned,
                      r.table_namespace, r.table_name, r.table_path, r.table_schema,
                      r.properties, r.partitions, r.table_domain, r.creator,
                      r.table_schema_arrow_ipc, r.table_schema_arrow_ipc_json_hash,
                      r.table_missing, r.commit_pos, r.commit_id,
                      c.commit_id AS matched_commit_id, c.committed,
                      c.file_ops, c.timestamp AS commit_ts
               FROM refs r
               LEFT JOIN {ns}.data_commit_info c
                 ON c.table_id = r.table_id AND c.partition_desc = r.partition_desc
                AND c.commit_id = r.commit_id
             ), readiness AS (
               SELECT table_id, partition_desc,
                      count(*) AS ref_rows,
                      count(DISTINCT commit_id) AS distinct_refs,
                      count(DISTINCT commit_pos) AS distinct_pos,
                      sum(CASE WHEN matched_commit_id IS NULL THEN 1 ELSE 0 END) AS missing,
                      sum(CASE WHEN matched_commit_id IS NOT NULL
                                AND NOT coalesce(committed, false) THEN 1 ELSE 0 END) AS uncommitted,
                      max(CASE WHEN table_missing THEN 1 ELSE 0 END) AS table_missing
               FROM joined GROUP BY table_id, partition_desc
             ), ready AS (
               SELECT j.* FROM joined j JOIN readiness d
                 ON d.table_id = j.table_id AND d.partition_desc = j.partition_desc
               WHERE d.missing = 0 AND d.uncommitted = 0
                 AND coalesce(d.table_missing, 0) = 0
                 AND d.ref_rows = d.distinct_refs AND d.ref_rows = d.distinct_pos
             ), expanded AS (
               SELECT *, unnest(mirror_file_ops(file_ops)) AS op FROM ready
             ), ops AS (
               SELECT *, op.op_pos AS op_pos, op.path AS path, op.file_op AS file_op,
                      op.size AS size, op.file_exist_cols AS file_exist_cols FROM expanded
             ), replayed AS (
               SELECT *, sum(CASE WHEN file_op = 'del' THEN 1 ELSE 0 END)
                          OVER (PARTITION BY table_id, partition_desc, path
                                ORDER BY commit_pos, op_pos
                                ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS later_deletes
               FROM ops
             )
             SELECT table_id, partition_desc, version, commit_op, timestamp,
                    expression, domain, pinned,
                    table_namespace, table_name, table_path, table_schema,
                    properties, partitions, table_domain, creator,
                    table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash,
                    mirror_snapshot(snapshot) AS ids,
                    path, size, file_exist_cols, commit_ts, commit_pos, op_pos
             FROM replayed WHERE file_op = 'add' AND later_deletes = 0"
        );
        let mut groups: BTreeMap<(String, String), DiscoveryGroup> = BTreeMap::new();
        for batch in self.metadata_session.sql(&sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let key = (row.text("table_id")?, row.text("partition_desc")?);
                let group = match groups.entry(key) {
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        entry.into_mut()
                    }
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let table = table_info_from_row(&row, "table_domain")?;
                        let partition = PartitionInfo {
                            table_id: row.text("table_id")?,
                            partition_desc: row.text("partition_desc")?,
                            version: i32::try_from(row.value("version")?)?,
                            snapshot: snapshot_ids(row.value("ids")?)?,
                            commit_op: CommitOp::from_str_name(&row.text("commit_op")?)
                                .ok_or_else(|| invalid("invalid commit_op"))?
                                as i32,
                            timestamp: row.i64("timestamp")?,
                            expression: row.text("expression")?,
                            domain: row.text("domain")?,
                            pinned: bool::try_from(row.value("pinned")?)?,
                        };
                        entry.insert(DiscoveryGroup {
                            table,
                            partition,
                            files: Vec::new(),
                        })
                    }
                };
                group.files.push(DiscoveryGroupFile {
                    commit_pos: row.i64("commit_pos")?,
                    op_pos: row.i64("op_pos")?,
                    path: row.text("path")?,
                    size: row.i64("size")?,
                    file_exist_cols: row.text("file_exist_cols")?,
                    timestamp: row.i64("commit_ts")?,
                });
            }
        }
        Ok(finish_discovery_groups(groups.into_values().collect()))
    }

    /// The IVM statements maintaining the discovery views, in dependency
    /// order: heads → refs / ops_raw → ops → ready → active. The active
    /// statement's refresh (with upstream refresh enabled) replays the
    /// whole chain incrementally.
    #[cfg(feature = "ivm")]
    fn ivm_statements(&self, ns: &str, del_max_value_column: &str) -> Vec<String> {
        vec![
            format!(
                "INSERT INTO {ns}.compaction_heads \
                 SELECT table_id, partition_desc, version, commit_op, timestamp, \
                        snapshot, expression, domain, pinned \
                 FROM (SELECT *, row_number() OVER (PARTITION BY table_id, partition_desc \
                                                     ORDER BY version DESC) AS rn \
                       FROM {ns}.partition_info) t WHERE rn <= 1"
            ),
            format!(
                "INSERT INTO {ns}.compaction_refs \
                 SELECT table_id, partition_desc, u.commit_pos, u.commit_id \
                 FROM (SELECT *, unnest(mirror_snapshot_refs(snapshot)) AS u \
                       FROM {ns}.compaction_heads) t"
            ),
            format!(
                "INSERT INTO {ns}.compaction_ops_raw \
                 SELECT table_id, partition_desc, commit_id, timestamp, \
                        u.op_pos, u.path, u.file_op, u.size, u.file_exist_cols \
                 FROM (SELECT *, unnest(mirror_file_ops(file_ops)) AS u \
                       FROM {ns}.data_commit_info WHERE committed) t"
            ),
            format!(
                "INSERT INTO {ns}.compaction_ops \
                 SELECT table_id, partition_desc, commit_id, timestamp, \
                        op_pos, path, file_op, size, file_exist_cols, \
                        CASE WHEN file_op = 'del' THEN 1 ELSE 0 END AS is_del \
                 FROM {ns}.compaction_ops_raw"
            ),
            format!(
                "INSERT INTO {ns}.compaction_bad_refs \
                 SELECT r.table_id, r.partition_desc, r.commit_id, r.__ivm_pos \
                 FROM {ns}.compaction_refs r \
                 WHERE NOT EXISTS (SELECT 1 FROM {ns}.data_commit_info c \
                                   WHERE c.table_id = r.table_id \
                                     AND c.partition_desc = r.partition_desc \
                                     AND c.commit_id = r.commit_id AND c.committed)"
            ),
            format!(
                "INSERT INTO {ns}.compaction_refs_keys \
                 SELECT DISTINCT table_id, partition_desc FROM {ns}.compaction_refs"
            ),
            format!(
                "INSERT INTO {ns}.compaction_bad_keys \
                 SELECT DISTINCT table_id, partition_desc FROM {ns}.compaction_bad_refs"
            ),
            format!(
                "INSERT INTO {ns}.compaction_ready \
                 SELECT k.table_id, k.partition_desc \
                 FROM {ns}.compaction_refs_keys k \
                 WHERE NOT EXISTS (SELECT 1 FROM {ns}.compaction_bad_keys b \
                                   WHERE b.table_id = k.table_id \
                                     AND b.partition_desc = k.partition_desc)"
            ),
            format!(
                "INSERT INTO {ns}.compaction_joined \
                 SELECT r.table_id AS table_id, r.partition_desc AS partition_desc, \
                        r.commit_id AS commit_id, r.commit_pos AS commit_pos, \
                        o.op_pos AS op_pos, o.path AS path, o.size AS size, \
                        o.file_exist_cols AS file_exist_cols, \
                        o.timestamp AS commit_ts, o.is_del AS is_del, \
                        o.file_op AS file_op \
                 FROM {ns}.compaction_refs r \
                 JOIN {ns}.compaction_ops o \
                   ON o.table_id = r.table_id AND o.partition_desc = r.partition_desc \
                  AND o.commit_id = r.commit_id \
                 JOIN {ns}.compaction_ready d \
                   ON d.table_id = r.table_id AND d.partition_desc = r.partition_desc"
            ),
            format!(
                "INSERT INTO {ns}.compaction_del_max \
                 SELECT table_id, partition_desc, path, \
                        MAX(commit_pos * 4294967296 + op_pos) AS max_del \
                 FROM {ns}.compaction_joined WHERE is_del = 1 \
                 GROUP BY table_id, partition_desc, path"
            ),
            format!(
                "INSERT INTO {ns}.compaction_lookup \
                 SELECT j.table_id, j.partition_desc, j.commit_id, \
                        j.commit_pos, j.op_pos, j.size, j.file_exist_cols, \
                        j.commit_ts, j.is_del, j.file_op, m.{del_max_value_column} AS max_del \
                 FROM {ns}.compaction_joined j \
                 LEFT JOIN {ns}.compaction_del_max m \
                   ON m.table_id = j.table_id AND m.partition_desc = j.partition_desc \
                  AND m.path = j.path"
            ),
            format!(
                "INSERT INTO {ns}.compaction_active \
                 SELECT table_id, partition_desc, commit_id, commit_pos, \
                        op_pos, path, size, file_exist_cols, commit_ts \
                 FROM {ns}.compaction_lookup \
                 WHERE is_del = 0 \
                   AND (max_del IS NULL OR commit_pos * 4294967296 + op_pos > max_del)"
            ),
        ]
    }

    #[cfg(feature = "ivm")]
    fn ivm_executor(&self) -> lakesoul_ivm::IvmSqlExecutor {
        lakesoul_ivm::IvmSqlExecutor::with_shared_runtime(
            self.ivm_runtime.clone().expect("IVM runtime ensured"),
        )
        .with_session(self.ivm_session.clone().expect("IVM session ensured"))
        .with_refresh_upstream(true)
    }

    /// Build the IVM runtime for mirror discovery and create the view
    /// tables (in the mirror namespace, next to the mirrored tables) when
    /// they do not exist yet, then bootstrap every view once. Without the
    /// `ivm` feature this is a no-op and discovery stays on the SQL path.
    #[cfg(feature = "ivm")]
    pub async fn ensure_ivm_views(
        &mut self,
        source: &lakesoul_metadata::MetaDataClient,
    ) -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use lakesoul_ivm::{
            IVM_EPOCH_COLUMN, IVM_FANOUT_POS_COLUMN, IVM_ROW_KINDS_COLUMN, IvmMetadata,
            IvmRuntime, IvmRuntimeConfig, IvmTable, IvmTableOptions,
            fanout_mv_schema_for,
        };
        let ns_name = self.mirror_namespace()?.to_owned();
        let ns = format!("\"{ns_name}\"");
        // The executor plans against this plain session: the LakeSoul
        // catalog hides IVM-internal tables, so every table the statements
        // reference is registered here as a provider below.
        let mut session_config = SessionConfig::new();
        session_config
            .options_mut()
            .sql_parser
            .enable_ident_normalization = false;
        let session = SessionContext::new_with_config(session_config);
        register_mirror_functions(&session);
        session
            .sql(&format!("CREATE SCHEMA IF NOT EXISTS {ns}"))
            .await
            .map_err(|error| invalid(error.to_string()))?
            .collect()
            .await
            .map_err(|error| invalid(error.to_string()))?;
        let pool = source.pooled_client().lock().await.clone();
        let registrations: DiscoveryRegistrations =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let config = IvmRuntimeConfig::from_session(&session).with_session_factory(
            Arc::new(DiscoverySessionFactory {
                config: session.copied_config(),
                namespace: ns_name.clone(),
                registrations: registrations.clone(),
            }),
        );
        let runtime = Arc::new(IvmRuntime::new(
            source.clone(),
            IvmMetadata::from_pool(pool),
            config,
        ));
        runtime
            .init_schema()
            .await
            .map_err(|error| invalid(error.to_string()))?;
        let mirror_info = |name: &'static str| {
            let ns_name = ns_name.clone();
            async move {
                source
                    .get_table_info_by_table_name(name, &ns_name)
                    .await
                    .map_err(|error| invalid(error.to_string()))
            }
        };
        let part_info = mirror_info("partition_info").await?.ok_or_else(|| {
            invalid(format!("mirror partition_info not found in {ns_name}"))
        })?;
        let commits_info = mirror_info("data_commit_info").await?.ok_or_else(|| {
            invalid(format!("mirror data_commit_info not found in {ns_name}"))
        })?;
        let parent_path = commits_info
            .table_path
            .rsplit_once('/')
            .map(|(parent, _)| parent.to_string())
            .filter(|parent| !parent.is_empty())
            .ok_or_else(|| invalid("mirror table path has no parent directory"))?;
        let part_table = IvmTable::from_table_info(&part_info)
            .map_err(|error| invalid(error.to_string()))?;
        let commits_table = IvmTable::from_table_info(&commits_info)
            .map_err(|error| invalid(error.to_string()))?;
        let with_bookkeeping = |schema: &Schema| {
            let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
            if !fields.iter().any(|f| f.name() == IVM_ROW_KINDS_COLUMN) {
                fields.push(Arc::new(Field::new(
                    IVM_ROW_KINDS_COLUMN,
                    DataType::Utf8,
                    false,
                )));
            }
            if !fields.iter().any(|f| f.name() == IVM_EPOCH_COLUMN) {
                fields.push(Arc::new(Field::new(
                    IVM_EPOCH_COLUMN,
                    DataType::Int64,
                    false,
                )));
            }
            Arc::new(Schema::new(fields))
        };
        let text_field = |schema: &Schema, name: &str| -> Arc<Field> {
            schema
                .field_with_name(name)
                .map(|field| Arc::new(field.clone()))
                .unwrap_or_else(|_| Arc::new(Field::new(name, DataType::Utf8, true)))
        };
        let heads_schema = {
            // Exactly the columns the heads statement projects (the mirror
            // partition_info may carry extra columns like rowKinds that the
            // view does not select), plus the bookkeeping columns.
            let projected = Schema::new(
                [
                    "table_id",
                    "partition_desc",
                    "version",
                    "commit_op",
                    "timestamp",
                    "snapshot",
                    "expression",
                    "domain",
                    "pinned",
                ]
                .iter()
                .map(|name| {
                    part_table
                        .schema
                        .field_with_name(name)
                        .map(|field| Arc::new(field.clone()))
                        .unwrap_or_else(|_| {
                            Arc::new(Field::new(*name, DataType::Utf8, true))
                        })
                })
                .collect::<Vec<_>>(),
            );
            with_bookkeeping(&projected)
        };
        let refs_schema = fanout_mv_schema_for(
            &part_table.schema,
            &["table_id".to_string(), "partition_desc".to_string()],
            &[],
            &[
                ("commit_pos".to_string(), DataType::Int64),
                ("commit_id".to_string(), DataType::Utf8),
            ],
        )
        .map_err(|error| invalid(error.to_string()))?;
        let element_fields = [
            ("op_pos", DataType::Int64),
            ("path", DataType::Utf8),
            ("file_op", DataType::Utf8),
            ("size", DataType::Int64),
            ("file_exist_cols", DataType::Utf8),
        ];
        let ops_raw_schema = fanout_mv_schema_for(
            &commits_table.schema,
            &[
                "table_id".to_string(),
                "partition_desc".to_string(),
                "commit_id".to_string(),
            ],
            &["timestamp".to_string()],
            &element_fields
                .iter()
                .map(|(name, ty)| (name.to_string(), ty.clone()))
                .collect::<Vec<_>>(),
        )
        .map_err(|error| invalid(error.to_string()))?;
        let ops_schema = {
            // The projection omits __ivm_pos (the fan-out identity column);
            // the row view materializes it after the projected columns.
            let mut fields: Vec<_> = ops_raw_schema
                .fields()
                .iter()
                .filter(|field| {
                    field.name() != IVM_ROW_KINDS_COLUMN
                        && field.name() != IVM_EPOCH_COLUMN
                        && field.name() != IVM_FANOUT_POS_COLUMN
                })
                .cloned()
                .collect();
            fields.push(Arc::new(Field::new("is_del", DataType::Int64, false)));
            fields.push(Arc::new(Field::new(
                IVM_FANOUT_POS_COLUMN,
                DataType::Int64,
                false,
            )));
            fields.push(Arc::new(Field::new(
                IVM_ROW_KINDS_COLUMN,
                DataType::Utf8,
                false,
            )));
            fields.push(Arc::new(Field::new(
                IVM_EPOCH_COLUMN,
                DataType::Int64,
                false,
            )));
            Arc::new(Schema::new(fields))
        };
        // SELECT DISTINCT maintains as a count-only SUM/COUNT view: keys
        // plus sum_v / count_v / __ivm_nonnull_count and the bookkeeping.
        let sum_count_schema = |table: &lakesoul_ivm::IvmTable| {
            Arc::new(Schema::new(vec![
                text_field(&table.schema, "table_id"),
                text_field(&table.schema, "partition_desc"),
                Arc::new(Field::new(
                    lakesoul_ivm::IVM_SUM_COLUMN,
                    DataType::Int64,
                    true,
                )),
                Arc::new(Field::new(
                    lakesoul_ivm::IVM_COUNT_COLUMN,
                    DataType::Int64,
                    false,
                )),
                Arc::new(Field::new(
                    lakesoul_ivm::IVM_NONNULL_COUNT_COLUMN,
                    DataType::Int64,
                    false,
                )),
                Arc::new(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false)),
                Arc::new(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false)),
            ]))
        };
        let ready_schema = Arc::new(Schema::new(vec![
            text_field(&part_table.schema, "table_id"),
            text_field(&part_table.schema, "partition_desc"),
            Arc::new(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false)),
            Arc::new(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false)),
        ]));
        // Joined refs x ops x ready (multi-way join), del_max (per-path max
        // delete position), lookup (joined left-joined to del_max) and the
        // active row projection over the lookup. Schemas are computed with
        // the same helpers the executor derives its expectations from.
        let joined_columns: Vec<lakesoul_ivm::MultiJoinColumn> = [
            (0, "table_id", "table_id"),
            (0, "partition_desc", "partition_desc"),
            (0, "commit_id", "commit_id"),
            (0, "commit_pos", "commit_pos"),
            (1, "op_pos", "op_pos"),
            (1, "path", "path"),
            (1, "size", "size"),
            (1, "file_exist_cols", "file_exist_cols"),
            (1, "timestamp", "commit_ts"),
            (1, "is_del", "is_del"),
            (1, "file_op", "file_op"),
        ]
        .iter()
        .map(|(source, column, name)| lakesoul_ivm::MultiJoinColumn {
            source: *source,
            column: column.to_string(),
            name: name.to_string(),
        })
        .collect();
        let joined_source_pks: Vec<Vec<String>> = vec![
            vec![
                "table_id".to_string(),
                "partition_desc".to_string(),
                IVM_FANOUT_POS_COLUMN.to_string(),
            ],
            vec![
                "table_id".to_string(),
                "partition_desc".to_string(),
                "commit_id".to_string(),
                IVM_FANOUT_POS_COLUMN.to_string(),
            ],
            vec!["table_id".to_string(), "partition_desc".to_string()],
        ];
        let joined_schema = lakesoul_ivm::multi_join_mv_schema_for(
            &[
                refs_schema.clone(),
                ops_schema.clone(),
                ready_schema.clone(),
            ],
            &joined_source_pks,
            &joined_columns,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let joined_pk = lakesoul_ivm::multi_join_primary_keys(&joined_source_pks);
        let del_max_schema = lakesoul_ivm::min_max_groups_mv_schema_for(
            &joined_schema,
            &[
                "table_id".to_string(),
                "partition_desc".to_string(),
                "path".to_string(),
            ],
            &[],
            None,
            Some("commit_pos * 4294967296 + op_pos"),
            lakesoul_ivm::MinMaxKind::Max,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let del_max_value_column = del_max_schema
            .fields()
            .iter()
            .find(|f| {
                ![
                    "table_id",
                    "partition_desc",
                    "path",
                    IVM_ROW_KINDS_COLUMN,
                    IVM_EPOCH_COLUMN,
                ]
                .contains(&f.name().as_str())
            })
            .map(|f| f.name().clone())
            .unwrap_or_else(|| "value".to_string());
        self.ivm_del_max_column = Some(del_max_value_column.clone());
        let lookup_output_columns: Vec<lakesoul_ivm::JoinOutputColumn> = [
            (lakesoul_ivm::JoinSide::Left, "commit_id", "commit_id"),
            (lakesoul_ivm::JoinSide::Left, "commit_pos", "commit_pos"),
            (lakesoul_ivm::JoinSide::Left, "op_pos", "op_pos"),
            (lakesoul_ivm::JoinSide::Left, "size", "size"),
            (
                lakesoul_ivm::JoinSide::Left,
                "file_exist_cols",
                "file_exist_cols",
            ),
            (lakesoul_ivm::JoinSide::Left, "commit_ts", "commit_ts"),
            (lakesoul_ivm::JoinSide::Left, "is_del", "is_del"),
            (lakesoul_ivm::JoinSide::Left, "file_op", "file_op"),
            (
                lakesoul_ivm::JoinSide::Right,
                del_max_value_column.as_str(),
                "max_del",
            ),
        ]
        .iter()
        .map(|(side, column, name)| lakesoul_ivm::JoinOutputColumn {
            side: *side,
            column: column.to_string(),
            name: name.to_string(),
        })
        .collect();
        let lookup_schema = lakesoul_ivm::wide_lookup_join_view_schema_for(
            &joined_schema,
            &del_max_schema,
            &joined_pk,
            &[
                "partition_desc".to_string(),
                "path".to_string(),
                "table_id".to_string(),
            ],
            &lakesoul_ivm::JoinKeyExprs::default(),
            &lookup_output_columns,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let active_schema = {
            let selected = [
                "table_id",
                "partition_desc",
                "commit_id",
                "commit_pos",
                "op_pos",
                "path",
                "size",
                "file_exist_cols",
                "commit_ts",
            ];
            let mut fields: Vec<Arc<Field>> = selected
                .iter()
                .map(|name| {
                    lookup_schema
                        .field_with_name(name)
                        .map(|f| Arc::new(f.clone()))
                        .unwrap_or_else(|_| {
                            Arc::new(Field::new(*name, DataType::Utf8, true))
                        })
                })
                .collect();
            for key in &joined_pk {
                if !selected.contains(&key.as_str()) {
                    fields.push(Arc::new(
                        lookup_schema.field_with_name(key).cloned().unwrap_or_else(
                            |_| Field::new(key.clone(), DataType::Utf8, true),
                        ),
                    ));
                }
            }
            fields.push(Arc::new(Field::new(
                IVM_ROW_KINDS_COLUMN,
                DataType::Utf8,
                false,
            )));
            fields.push(Arc::new(Field::new(
                IVM_EPOCH_COLUMN,
                DataType::Int64,
                false,
            )));
            Arc::new(Schema::new(fields))
        };
        let tables: Vec<(&str, SchemaRef, Vec<String>, Vec<String>)> = vec![
            (
                "compaction_heads",
                heads_schema,
                vec!["table_id".into(), "partition_desc".into()],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_refs",
                refs_schema,
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    IVM_FANOUT_POS_COLUMN.into(),
                ],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_ops_raw",
                ops_raw_schema,
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                    IVM_FANOUT_POS_COLUMN.into(),
                ],
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                ],
            ),
            (
                "compaction_ops",
                ops_schema,
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                    IVM_FANOUT_POS_COLUMN.into(),
                ],
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                ],
            ),
            (
                "compaction_bad_refs",
                Arc::new(Schema::new(vec![
                    text_field(&part_table.schema, "table_id"),
                    text_field(&part_table.schema, "partition_desc"),
                    Arc::new(Field::new("commit_id", DataType::Utf8, true)),
                    Arc::new(Field::new(IVM_FANOUT_POS_COLUMN, DataType::Int64, false)),
                    Arc::new(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false)),
                    Arc::new(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false)),
                ])),
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    IVM_FANOUT_POS_COLUMN.into(),
                ],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_refs_keys",
                sum_count_schema(&part_table),
                vec!["table_id".into(), "partition_desc".into()],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_bad_keys",
                sum_count_schema(&part_table),
                vec!["table_id".into(), "partition_desc".into()],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_ready",
                ready_schema,
                vec!["table_id".into(), "partition_desc".into()],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "compaction_joined",
                joined_schema,
                joined_pk.clone(),
                vec![
                    "__pk0_table_id".to_string(),
                    "__pk0_partition_desc".to_string(),
                ],
            ),
            (
                "compaction_del_max",
                del_max_schema,
                vec![
                    "table_id".to_string(),
                    "partition_desc".to_string(),
                    "path".to_string(),
                ],
                vec![
                    "table_id".to_string(),
                    "partition_desc".to_string(),
                    "path".to_string(),
                ],
            ),
            (
                "compaction_lookup",
                lookup_schema,
                joined_pk.clone(),
                vec![
                    "__pk0_table_id".to_string(),
                    "__pk0_partition_desc".to_string(),
                ],
            ),
            (
                "compaction_active",
                active_schema,
                joined_pk,
                vec![
                    "__pk0_table_id".to_string(),
                    "__pk0_partition_desc".to_string(),
                ],
            ),
        ];
        for (name, schema, primary_keys, bucket_columns) in &tables {
            if source
                .get_table_info_by_table_name(name, &ns_name)
                .await
                .map_err(|error| invalid(error.to_string()))?
                .is_some()
            {
                continue;
            }
            runtime
                .create_table(
                    IvmTableOptions::new(
                        *name,
                        format!("{parent_path}/{name}"),
                        schema.clone(),
                    )
                    .with_namespace(ns_name.clone())
                    .with_domain(part_info.domain.clone())
                    .with_creator(part_info.creator.clone())
                    .with_primary_keys(primary_keys.clone())
                    .with_bucket_columns(bucket_columns.clone())
                    .with_cdc_column(IVM_ROW_KINDS_COLUMN),
                )
                .await
                .map_err(|error| invalid(error.to_string()))?;
        }
        // Register every table the statements reference (the three mirror
        // tables plus the six views) under both its bare name and its
        // mirror-namespace-qualified name.
        let table_info_info = source
            .get_table_info_by_table_name("table_info", &ns_name)
            .await
            .map_err(|error| invalid(error.to_string()))?
            .ok_or_else(|| {
                invalid(format!("mirror table_info not found in {ns_name}"))
            })?;
        let mut registered: Vec<IvmTable> = vec![
            part_table,
            commits_table,
            IvmTable::from_table_info(&table_info_info)
                .map_err(|error| invalid(error.to_string()))?,
        ];
        for (name, ..) in &tables {
            let info = source
                .get_table_info_by_table_name(name, &ns_name)
                .await
                .map_err(|error| invalid(error.to_string()))?
                .ok_or_else(|| invalid(format!("discovery view {name} not found")))?;
            registered.push(
                IvmTable::from_table_info(&info)
                    .map_err(|error| invalid(error.to_string()))?,
            );
        }
        for table in registered {
            let provider: Arc<dyn datafusion::catalog::TableProvider> =
                Arc::new(runtime.table_provider(&table));
            session
                .register_table(table.table_name.as_str(), provider.clone())
                .map_err(|error| invalid(error.to_string()))?;
            let qualified = format!("{ns_name}.{}", table.table_name);
            session
                .register_table(qualified.as_str(), provider.clone())
                .map_err(|error| invalid(error.to_string()))?;
            registrations.lock().unwrap().push((qualified, provider));
        }
        self.ivm_runtime = Some(runtime);
        self.ivm_session = Some(session);
        let executor = self.ivm_executor();
        for statement in self
            .ivm_statements(&ns, self.ivm_del_max_column.as_deref().unwrap_or("value"))
        {
            executor
                .execute(&statement)
                .await
                .map_err(|error| invalid(error.to_string()))?;
        }
        Ok(())
    }

    #[cfg(not(feature = "ivm"))]
    pub async fn ensure_ivm_views(
        &mut self,
        _source: &lakesoul_metadata::MetaDataClient,
    ) -> Result<()> {
        Ok(())
    }

    /// Refresh the mirror-view chain and read back the active snapshots.
    /// Partitions whose table metadata is missing, excluded, or whose
    /// snapshot repeats a commit id are skipped (the plain-SQL scan's
    /// readiness verdicts, enforced here in Rust where the aggregate
    /// views cannot express them).
    #[cfg(feature = "ivm")]
    pub async fn scan_ivm_snapshots(&self) -> Result<Vec<LoadedSnapshot>> {
        let ns_name = self.mirror_namespace()?.to_owned();
        let ns = format!("\"{ns_name}\"");
        let statements = self
            .ivm_statements(&ns, self.ivm_del_max_column.as_deref().unwrap_or("value"));
        self.ivm_executor()
            .execute(statements.last().expect("active statement"))
            .await
            .map_err(|error| invalid(error.to_string()))?;
        let session = self.ivm_session.as_ref().expect("IVM session ensured");

        let mut heads: BTreeMap<(String, String), PartitionInfo> = BTreeMap::new();
        let heads_sql = format!(
            "SELECT table_id, partition_desc, version, commit_op, timestamp, \
                    mirror_snapshot(snapshot) AS ids, expression, domain, pinned \
             FROM {ns}.compaction_heads"
        );
        for batch in session.sql(&heads_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let partition = PartitionInfo {
                    table_id: row.text("table_id")?,
                    partition_desc: row.text("partition_desc")?,
                    version: i32::try_from(row.value("version")?)?,
                    snapshot: snapshot_ids(row.value("ids")?)?,
                    commit_op: CommitOp::from_str_name(&row.text("commit_op")?)
                        .ok_or_else(|| invalid("invalid commit_op"))?
                        as i32,
                    timestamp: row.i64("timestamp")?,
                    expression: row.text("expression")?,
                    domain: row.text("domain")?,
                    pinned: bool::try_from(row.value("pinned")?)?,
                };
                heads.insert(
                    (partition.table_id.clone(), partition.partition_desc.clone()),
                    partition,
                );
            }
        }
        let mut tables: HashMap<String, TableInfo> = HashMap::new();
        let tables_sql = format!("SELECT * FROM {ns}.table_info");
        for batch in session.sql(&tables_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let table = table_info_from_row(&row, "domain")?;
                if tables.insert(table.table_id.clone(), table).is_some() {
                    return Err(invalid("duplicate mirrored table_id"));
                }
            }
        }
        let excluded = |table: &TableInfo| {
            (!self.config.include_mirror_namespace && table.table_namespace == ns_name)
                || self
                    .config
                    .excluded_namespaces
                    .contains(&table.table_namespace)
                || self
                    .config
                    .excluded_tables
                    .contains(&(table.table_namespace.clone(), table.table_name.clone()))
        };
        let mut groups: BTreeMap<(String, String), DiscoveryGroup> = BTreeMap::new();
        let mut seen_commits: HashMap<(String, String, String), i64> = HashMap::new();
        let mut invalid_groups: BTreeSet<(String, String)> = BTreeSet::new();
        let active_sql = format!(
            "SELECT table_id, partition_desc, commit_id, commit_pos, op_pos, \
                    path, size, file_exist_cols, commit_ts \
             FROM {ns}.compaction_active"
        );
        for batch in session.sql(&active_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let key = (row.text("table_id")?, row.text("partition_desc")?);
                if invalid_groups.contains(&key) {
                    continue;
                }
                let commit_id = row.text("commit_id")?;
                let commit_pos = row.i64("commit_pos")?;
                let seen_key = (key.0.clone(), key.1.clone(), commit_id);
                match seen_commits.get(&seen_key) {
                    Some(existing) if *existing != commit_pos => {
                        invalid_groups.insert(key);
                        continue;
                    }
                    _ => {
                        seen_commits.insert(seen_key, commit_pos);
                    }
                }
                let group = match groups.entry(key.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => {
                        entry.into_mut()
                    }
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let (Some(partition), Some(table)) =
                            (heads.get(&key).cloned(), tables.get(&key.0).cloned())
                        else {
                            invalid_groups.insert(key);
                            continue;
                        };
                        if excluded(&table) {
                            invalid_groups.insert(key);
                            continue;
                        }
                        entry.insert(DiscoveryGroup {
                            table,
                            partition,
                            files: Vec::new(),
                        })
                    }
                };
                group.files.push(DiscoveryGroupFile {
                    commit_pos,
                    op_pos: row.i64("op_pos")?,
                    path: row.text("path")?,
                    size: row.i64("size")?,
                    file_exist_cols: row.text("file_exist_cols")?,
                    timestamp: row.i64("commit_ts")?,
                });
            }
        }
        groups.retain(|key, _| !invalid_groups.contains(key));
        if !invalid_groups.is_empty() {
            metrics::counter!("lakesoul_compaction_invalid_partitions_total")
                .increment(invalid_groups.len() as u64);
        }
        Ok(finish_discovery_groups(groups.into_values().collect()))
    }
}

/// One active file before level/bucket derivation, in replay order terms.
pub(super) struct DiscoveryGroupFile {
    pub(super) commit_pos: i64,
    pub(super) op_pos: i64,
    pub(super) path: String,
    pub(super) size: i64,
    pub(super) file_exist_cols: String,
    pub(super) timestamp: i64,
}

/// All active files of one ready head partition, before level/bucket
/// derivation. Shared by the plain-SQL scan and the IVM scan.
pub(super) struct DiscoveryGroup {
    pub(super) table: TableInfo,
    pub(super) partition: PartitionInfo,
    pub(super) files: Vec<DiscoveryGroupFile>,
}

/// Validate per-partition buckets/levels and build snapshots. A partition
/// failing validation is skipped (counted), never fatal to the scan.
pub(super) fn finish_discovery_groups(
    groups: Vec<DiscoveryGroup>,
) -> Vec<LoadedSnapshot> {
    let mut snapshots = Vec::with_capacity(groups.len());
    for group in &groups {
        let built = (|group: &DiscoveryGroup| -> Result<LoadedSnapshot> {
            let buckets = bucket_count(&group.table)?;
            let mut files: Vec<&DiscoveryGroupFile> = group.files.iter().collect();
            files.sort_by_key(|file| (file.commit_pos, file.op_pos));
            let mut active_files = Vec::with_capacity(files.len());
            for file in files {
                let level = file_level(&group.table.table_path, &file.path)?;
                let filename = file.path.rsplit('/').next().unwrap_or_default();
                let bucket_id =
                    DataFileInfo::parse_bucket_id(filename).filter(|id| *id >= 0);
                if let Some(count) = buckets
                    && bucket_id.is_none_or(|id| id as usize >= count)
                {
                    return Err(invalid(format!(
                        "invalid compaction bucket for {} (table {})",
                        file.path, group.table.table_id
                    )));
                }
                active_files.push(CompactionFile {
                    level,
                    file: DataFileInfo {
                        bucket_id,
                        path: file.path.clone(),
                        file_op: "add".into(),
                        size: file.size,
                        file_exist_cols: file.file_exist_cols.clone(),
                        modification_time: file.timestamp,
                        partition_desc: group.partition.partition_desc.clone(),
                    },
                });
            }
            // Preserve every surviving add, including repeated paths, as in Spark replay.
            active_files.sort_by_key(|file| Reverse(file.level));
            Ok(LoadedSnapshot::from_discovery(
                group.table.clone(),
                group.partition.clone(),
                active_files,
            ))
        })(group);
        match built {
            Ok(snapshot) => snapshots.push(snapshot),
            Err(error) => {
                metrics::counter!("lakesoul_compaction_invalid_partitions_total")
                    .increment(1);
                warn!(table = %group.table.table_id, partition = %group.partition.partition_desc, %error,
                      "skipping compaction partition with invalid active files");
            }
        }
    }
    snapshots
}

#[cfg(test)]
mod tests {
    use super::*;

    // The commit UUIDs sort in the opposite order to the snapshot.
    const FIRST: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    const SECOND: &str = "00000000-0000-0000-0000-000000000002";

    #[tokio::test]
    async fn null_snapshot_is_invalid_while_empty_json_array_is_valid() -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(
            "CREATE TABLE lakesoul_meta.table_info AS SELECT 't' AS table_id,
                 'sales' AS table_namespace, 'orders' AS table_name",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "CREATE TABLE lakesoul_meta.partition_info (
                 table_id VARCHAR NOT NULL, partition_desc VARCHAR NOT NULL,
                 version INT NOT NULL, commit_op VARCHAR NOT NULL, timestamp BIGINT NOT NULL,
                 snapshot VARCHAR, expression VARCHAR NOT NULL, domain VARCHAR NOT NULL,
                 pinned BOOLEAN NOT NULL
             )",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "INSERT INTO lakesoul_meta.partition_info VALUES
                 ('t','-5',1,'UpdateCommit',10,'[]','','public',false)",
        )
        .await?
        .collect()
        .await?;
        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let partitions = coordinator.scan_candidates().await?;
        let [head] = partitions.as_slice() else {
            panic!("expected one partition")
        };
        assert!(head.snapshot.is_empty());

        ctx.sql(
            "INSERT INTO lakesoul_meta.partition_info VALUES
                 ('t','-5',2,'UpdateCommit',20,NULL,'','public',false)",
        )
        .await?
        .collect()
        .await?;
        let error = coordinator.scan_candidates().await.unwrap_err().to_string();
        assert!(error.contains("NULL mirror JSON array"), "{error}");
        Ok(())
    }

    #[test]
    fn level_directory_precedes_partition_directories() -> Result<()> {
        assert_eq!(
            file_level("path", "path/compactdir2/d=1/part_0000.parquet")?,
            2
        );
        // Spark's classifier searches the full path. Discovery recognizes the
        // writer layout only: a nested directory of this name does not set the level.
        assert_eq!(
            file_level("path", "path/d=1/compactdir2/part_0000.parquet")?,
            0
        );
        Ok(())
    }

    #[tokio::test]
    async fn replay_preserves_repeated_adds_from_visible_commits() -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql("CREATE TABLE lakesoul_meta.table_info AS SELECT 't' AS table_id,
            'sales' AS table_namespace, 'orders' AS table_name, 'path' AS table_path,
            '{}' AS table_schema, CAST(NULL AS BYTEA) AS table_schema_arrow_ipc,
            '' AS table_schema_arrow_ipc_json_hash, '{}' AS properties, ';id' AS partitions,
            'public' AS domain, 'owner' AS creator").await?.collect().await?;
        ctx.sql(&format!(r#"CREATE TABLE lakesoul_meta.partition_info AS SELECT
            't' AS table_id, '-5' AS partition_desc, CAST(2 AS INT) AS version,
            'UpdateCommit' AS commit_op, CAST(20 AS BIGINT) AS timestamp,
            '["{SECOND}"]' AS snapshot, '' AS expression, 'public' AS domain, false AS pinned"#))
            .await?.collect().await?;
        let a = "path/a_0000.parquet";
        let b = "path/b_0000.parquet";
        let c = "path/c_0000.parquet";
        let add = |path: &str| serde_json::json!({"path":path,"file_op":"add","size":10,"file_exist_cols":"id"});
        let first = serde_json::json!([add(a), add(b)]);
        let second = serde_json::json!([add(a), {"path":b,"file_op":"del"}, add(c)]);
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT
            't' AS table_id, '-5' AS partition_desc, id AS commit_id, true AS committed,
            CAST(ts AS BIGINT) AS timestamp, file_ops FROM (VALUES
            ('{FIRST}',10,'{first}'),('{SECOND}',20,'{second}')) v(id,ts,file_ops)"
        ))
        .await?
        .collect()
        .await?;
        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let candidates = coordinator.scan_candidates().await?;
        let [replacement] = candidates.as_slice() else {
            panic!("expected one partition")
        };
        let SnapshotLoad::Ready(loaded) = coordinator.load_snapshot(replacement).await?
        else {
            panic!("replacement snapshot should be complete");
        };
        let files: Vec<_> = loaded
            .active_files()
            .iter()
            .map(|f| (f.file.path.as_str(), f.file.modification_time))
            .collect();
        assert_eq!(files, vec![(a, 20), (c, 20)]);

        // Keep the commit rows unchanged; only the snapshot's visibility changes.
        ctx.sql(&format!(
            r#"INSERT INTO lakesoul_meta.partition_info VALUES
            ('t','-5',3,'UpdateCommit',30,'["{FIRST}","{SECOND}"]','','public',false)"#
        ))
        .await?
        .collect()
        .await?;
        let candidates = coordinator.scan_candidates().await?;
        let [overlap] = candidates.as_slice() else {
            panic!("expected one partition")
        };
        assert_eq!(overlap.version, 3);
        let SnapshotLoad::Ready(loaded) = coordinator.load_snapshot(overlap).await?
        else {
            panic!("expected complete snapshot with both commits visible");
        };
        let files: Vec<_> = loaded
            .active_files()
            .iter()
            .map(|f| (f.file.path.as_str(), f.file.modification_time))
            .collect();
        assert_eq!(files, vec![(a, 10), (a, 20), (c, 20)]);
        Ok(())
    }

    #[tokio::test]
    async fn discovery_loads_unbucketed_files_for_both_table_property_encodings()
    -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(r#"CREATE TABLE lakesoul_meta.table_info AS SELECT
            table_id, 'sales' AS table_namespace, table_id AS table_name,
            'path' AS table_path, '{}' AS table_schema, CAST(NULL AS BYTEA) AS table_schema_arrow_ipc,
            '' AS table_schema_arrow_ipc_json_hash, properties, ';' AS partitions,
            'public' AS domain, 'owner' AS creator
            FROM (VALUES ('unspecified', '{}'), ('disabled', '{"hashBucketNum":"-1"}'))
            v(table_id, properties)"#).await?.collect().await?;
        let path = "path/part-00000-2dd664f9-d2c4-4ffe-878f-c6c70c1fb0cb-c000.parquet";
        let file_ops = serde_json::json!([{"path":path,"file_op":"add","size":10,"file_exist_cols":"id"}]);
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT
            table_id, '-5' AS partition_desc, '{FIRST}' AS commit_id, true AS committed,
            CAST(1 AS BIGINT) AS timestamp, '{file_ops}' AS file_ops
            FROM lakesoul_meta.table_info"
        ))
        .await?
        .collect()
        .await?;

        let coordinator = CompactionCoordinator::new(ctx, DiscoveryConfig::default());
        let (high, low) = Uuid::parse_str(FIRST).unwrap().as_u64_pair();
        for table_id in ["unspecified", "disabled"] {
            let partition = PartitionInfo {
                table_id: table_id.into(),
                partition_desc: "-5".into(),
                version: 1,
                snapshot: vec![entity::Uuid { high, low }],
                ..Default::default()
            };
            let SnapshotLoad::Ready(loaded) =
                coordinator.load_snapshot(&partition).await?
            else {
                panic!("expected complete snapshot for {table_id}");
            };
            let [active] = loaded.active_files() else {
                panic!("expected one active file for {table_id}");
            };
            assert_eq!(active.file.path, path);
            assert_eq!(active.file.bucket_id, None, "{table_id}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn discovery_uses_the_configured_mirror_namespace() -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA mirror_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(
            "CREATE TABLE mirror_meta.table_info AS SELECT 't' AS table_id,
                 'sales' AS table_namespace, 'orders' AS table_name, 'path' AS table_path,
                 '{}' AS table_schema, CAST(NULL AS BYTEA) AS table_schema_arrow_ipc,
                 '' AS table_schema_arrow_ipc_json_hash, '{\"hashBucketNum\":\"4\"}' AS properties,
                 ';id' AS partitions, 'public' AS domain, 'owner' AS creator",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(&format!(
            "CREATE TABLE mirror_meta.partition_info AS SELECT
             't' AS table_id, '-5' AS partition_desc, CAST(1 AS INT) AS version,
             'AppendCommit' AS commit_op, CAST(1 AS BIGINT) AS timestamp,
             '[\"{FIRST}\"]' AS snapshot, '' AS expression, 'public' AS domain, false AS pinned"
        ))
        .await?
        .collect()
        .await?;
        let path = "path/a_0000.parquet";
        let file_ops = serde_json::json!([{"path":path,"file_op":"add","size":10,"file_exist_cols":"id"}]);
        ctx.sql(&format!(
            "CREATE TABLE mirror_meta.data_commit_info AS SELECT
             't' AS table_id, '-5' AS partition_desc, '{FIRST}' AS commit_id,
             true AS committed, CAST(1 AS BIGINT) AS timestamp, '{file_ops}' AS file_ops"
        ))
        .await?
        .collect()
        .await?;

        let config = DiscoveryConfig {
            mirror_namespace: "mirror_meta".to_string(),
            ..Default::default()
        };
        let coordinator = CompactionCoordinator::new(ctx, config);
        let candidates = coordinator.scan_candidates().await?;
        let [partition] = candidates.as_slice() else {
            panic!("expected one partition")
        };
        let SnapshotLoad::Ready(loaded) = coordinator.load_snapshot(partition).await?
        else {
            panic!("expected complete snapshot")
        };
        let [active] = loaded.active_files() else {
            panic!("expected one active file")
        };
        assert_eq!(active.file.path, path);
        assert_eq!(active.file.bucket_id, Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn discovery_uses_the_selected_version_and_source_replay_order() -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql("CREATE TABLE lakesoul_meta.table_info AS SELECT 't' AS table_id,
            'sales' AS table_namespace, 'orders' AS table_name, 'path' AS table_path,
            '{}' AS table_schema, CAST(NULL AS BYTEA) AS table_schema_arrow_ipc,
            '' AS table_schema_arrow_ipc_json_hash, '{\"hashBucketNum\":\"4\"}' AS properties, ';id' AS partitions,
            'public' AS domain, 'owner' AS creator").await?.collect().await?;
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.partition_info AS SELECT
            't' AS table_id, '-5' AS partition_desc, CAST(version AS INT) AS version,
            'AppendCommit' AS commit_op, CAST(10 AS BIGINT) AS timestamp, snapshot,
            '' AS expression, 'public' AS domain, false AS pinned FROM
            (VALUES (1,'[]'),(2,'[\"{FIRST}\",\"{SECOND}\"]')) v(version,snapshot)"
        ))
        .await?
        .collect()
        .await?;
        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let candidates = coordinator.scan_candidates().await?;
        assert_eq!(candidates.len(), 1);
        let p = &candidates[0];
        assert_eq!(p.version, 2);
        let add = |path: &str| serde_json::json!({"path":path,"file_op":"add","size":10,"file_exist_cols":"id"});
        let a = "path/compactdir1/part_0001.parquet";
        let b = "path/part_0002.parquet";
        let c = "path/compactdir2/part_0000.parquet";
        let first = serde_json::json!([add(a), add(b), add(c)]);
        let second = serde_json::json!([{"path":a,"file_op":"del"},add(a)]);
        ctx.sql(&format!("CREATE TABLE lakesoul_meta.data_commit_info AS SELECT 't' AS table_id,
            '-5' AS partition_desc, commit_id, committed, CAST(1 AS BIGINT) AS timestamp, file_ops FROM
            (VALUES ('{SECOND}',true,'{second}'),('{FIRST}',true,'{first}')) v(commit_id,committed,file_ops)"))
            .await?.collect().await?;
        let SnapshotLoad::Ready(snapshot) = coordinator.load_snapshot(p).await? else {
            panic!("complete mirror")
        };
        let actual: Vec<_> = snapshot
            .active_files()
            .iter()
            .map(|f| (f.file.path.as_str(), f.level, f.file.bucket_id))
            .collect();
        assert_eq!(
            actual,
            vec![(c, 2, Some(0)), (a, 1, Some(1)), (b, 0, Some(2))]
        );

        let mut empty = p.clone();
        empty.snapshot.clear();
        assert!(
            matches!(coordinator.load_snapshot(&empty).await?, SnapshotLoad::Ready(s) if s.active_files().is_empty())
        );
        empty.table_id = "missing".into();
        assert!(matches!(
            coordinator.load_snapshot(&empty).await?,
            SnapshotLoad::NotReady {
                table_info_missing: true,
                ..
            }
        ));

        let mut config = DiscoveryConfig::default();
        config
            .excluded_tables
            .insert(("sales".into(), "orders".into()));
        assert!(
            CompactionCoordinator::new(ctx.clone(), config)
                .scan_candidates()
                .await?
                .is_empty()
        );

        for (ops, expected_error) in [
            (Some(serde_json::json!([{"path":a,"file_op":"del"}])), None),
            (
                Some(serde_json::json!([add("path/missing_bucket.parquet")])),
                Some("invalid compaction bucket"),
            ),
            (None, Some("NULL mirror JSON array")),
        ] {
            ctx.deregister_table("lakesoul_meta.data_commit_info")?;
            let json = ops
                .map(|v| format!("'{v}'"))
                .unwrap_or_else(|| "CAST(NULL AS VARCHAR)".into());
            ctx.sql(&format!(
                "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT 't' AS table_id,
                '-5' AS partition_desc, '{FIRST}' AS commit_id, true AS committed,
                CAST(1 AS BIGINT) AS timestamp, {json} AS file_ops"
            ))
            .await?
            .collect()
            .await?;
            let mut one = p.clone();
            one.snapshot.truncate(1);
            let result = coordinator.load_snapshot(&one).await;
            match expected_error {
                Some(message) => {
                    assert!(result.unwrap_err().to_string().contains(message))
                }
                None => assert!(
                    matches!(result?, SnapshotLoad::Ready(s) if s.active_files().is_empty())
                ),
            }
        }

        ctx.deregister_table("lakesoul_meta.data_commit_info")?;
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT 't' AS table_id,
            '-5' AS partition_desc, '{SECOND}' AS commit_id, false AS committed,
            CAST(1 AS BIGINT) AS timestamp, 'invalid until committed' AS file_ops"
        ))
        .await?
        .collect()
        .await?;
        let SnapshotLoad::NotReady {
            missing_commits,
            uncommitted_commits,
            table_info_missing,
        } = coordinator.load_snapshot(p).await?
        else {
            panic!("incomplete mirror")
        };
        assert!(!table_info_missing);
        assert_eq!(missing_commits, vec![Uuid::parse_str(FIRST).unwrap()]);
        assert_eq!(uncommitted_commits, vec![Uuid::parse_str(SECOND).unwrap()]);

        ctx.deregister_table("lakesoul_meta.data_commit_info")?;
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT 't' AS table_id,
            '-5' AS partition_desc, '{FIRST}' AS commit_id, true AS committed,
            CAST(1 AS BIGINT) AS timestamp, '[]' AS file_ops"
        ))
        .await?
        .collect()
        .await?;
        let mut repeated = p.clone();
        repeated.snapshot = vec![p.snapshot[0].clone(), p.snapshot[0].clone()];
        let error = coordinator
            .load_snapshot(&repeated)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!(
                "duplicate snapshot commit {FIRST} in t partition -5 version 2"
            )),
            "{error}"
        );

        // A unique input reference can still match two corrupted mirror rows.
        repeated.snapshot.truncate(1);
        ctx.sql(&format!(
            "INSERT INTO lakesoul_meta.data_commit_info VALUES
            ('t','-5','{FIRST}',true,2,'[]')"
        ))
        .await?
        .collect()
        .await?;
        let error = coordinator
            .load_snapshot(&repeated)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("duplicate mirrored commit row"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn datafusion_replays_only_the_selected_snapshot_with_exact_file_metadata()
    -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        let delete_commit = "00000000-0000-0000-0000-000000000004";
        let root = "s3://warehouse/orders";
        let part = "day=2026-11-23";
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(&format!(r#"CREATE TABLE lakesoul_meta.table_info AS SELECT
            'orders' AS table_id, 'sales' AS table_namespace, 'orders' AS table_name,
            '{root}' AS table_path, '{{}}' AS table_schema, CAST(NULL AS BYTEA) AS table_schema_arrow_ipc,
            '' AS table_schema_arrow_ipc_json_hash, '{{"hashBucketNum":"4"}}' AS properties,
            'day;id' AS partitions, 'public' AS domain, 'test' AS creator"#)).await?.collect().await?;
        ctx.sql(&format!(r#"CREATE TABLE lakesoul_meta.partition_info AS SELECT
            'orders' AS table_id, '{part}' AS partition_desc, CAST(7 AS INT) AS version,
            'AppendCommit' AS commit_op, CAST(300 AS BIGINT) AS timestamp,
            '["{FIRST}","{delete_commit}","{SECOND}"]' AS snapshot, '' AS expression, 'public' AS domain, false AS pinned"#))
            .await?.collect().await?;
        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let candidates = coordinator.scan_candidates().await?;
        assert_eq!(candidates.len(), 1);
        let selected = &candidates[0];

        // The mirror advances after discovery. Loading version 7 must keep its original references.
        let later = "00000000-0000-0000-0000-000000000003";
        ctx.sql(&format!(
            r#"INSERT INTO lakesoul_meta.partition_info VALUES
            ('orders','{part}',8,'AppendCommit',400,'["{later}"]','','public',false)"#
        ))
        .await?
        .collect()
        .await?;
        let a = format!("{root}/compactdir1/{part}/a_0001.parquet");
        let removed = format!("{root}/{part}/removed_0003.parquet");
        let z = format!("{root}/{part}/z_0002.parquet");
        let b = format!("{root}/{part}/b_0000.parquet");
        let high = format!("{root}/compactdir2/{part}/h_0003.parquet");
        let add = |path: &str, size: i64, cols: &str| serde_json::json!({"file_op":"add","path":path,"size":size,"file_exist_cols":cols});
        let del = |path: &str| serde_json::json!({"file_op":"del","path":path});
        let first = serde_json::json!([
            add(&a, 1, "old"),
            add(&removed, 2, "old"),
            add(&z, 17, "id,z")
        ]);
        let deletes = serde_json::json!([del(&removed), del(&a)]);
        let second = serde_json::json!([
            add(&b, 23, "id,b"),
            add(&a, 31, "id,updated"),
            add(&high, 41, "id,h")
        ]);
        let unrelated = serde_json::json!([del(&z)]);
        // Insert in reverse snapshot order and reverse timestamp order. Other tables,
        // partitions and unreferenced versions must never supply an operation.
        ctx.sql(&format!("CREATE TABLE lakesoul_meta.data_commit_info AS SELECT
            table_id, partition_desc, commit_id, true AS committed, CAST(ts AS BIGINT) AS timestamp, file_ops
            FROM (VALUES
              ('orders','{part}','{SECOND}',100,'{second}'),
              ('orders','{part}','{delete_commit}',150,'{deletes}'),
              ('orders','{part}','{FIRST}',200,'{first}'),
              ('orders','{part}','{later}',400,'malformed unreferenced file_ops'),
              ('other','{part}','{FIRST}',500,'{unrelated}'),
              ('orders','day=other','{SECOND}',500,'{unrelated}')
            ) v(table_id,partition_desc,commit_id,ts,file_ops)")).await?.collect().await?;

        let SnapshotLoad::Ready(snapshot) = coordinator.load_snapshot(selected).await?
        else {
            panic!("all commit rows for the selected version are present")
        };
        assert_eq!(snapshot.partition(), selected);
        assert_eq!(snapshot.partition().version, 7);
        let actual: Vec<_> = snapshot
            .active_files()
            .iter()
            .map(|f| (f.level, f.file.clone()))
            .collect();
        let expected = |path: String, bucket, size, cols: &str, timestamp| DataFileInfo {
            partition_desc: part.into(),
            path,
            file_op: "add".into(),
            size,
            bucket_id: Some(bucket),
            modification_time: timestamp,
            file_exist_cols: cols.into(),
        };
        // Hand-written oracle: newest surviving add for a follows a delete;
        // z and b share L0 and must stay in replay order despite their names/timestamps.
        assert_eq!(
            actual,
            vec![
                (2, expected(high, 3, 41, "id,h", 100)),
                (1, expected(a, 1, 31, "id,updated", 100)),
                (0, expected(z, 2, 17, "id,z", 200)),
                (0, expected(b, 0, 23, "id,b", 100)),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_matches_per_partition_replay_and_gates_readiness() -> Result<()> {
        const THIRD: &str = "00000000-0000-0000-0000-0000000000ac";
        const MISSING: &str = "00000000-0000-0000-0000-0000000000aa";
        const UNCOMMITTED: &str = "00000000-0000-0000-0000-0000000000ab";
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(
            "CREATE TABLE lakesoul_meta.table_info (table_id VARCHAR, table_namespace VARCHAR, \
             table_name VARCHAR, table_path VARCHAR, table_schema VARCHAR, properties VARCHAR, \
             partitions VARCHAR, domain VARCHAR, creator VARCHAR, \
             table_schema_arrow_ipc BYTEA, table_schema_arrow_ipc_json_hash VARCHAR)",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "INSERT INTO lakesoul_meta.table_info VALUES \
             ('t1','sales','orders','path','{}','{\"hashBucketNum\":\"4\"}',';id','public','owner',NULL,''), \
             ('t2','sales','users','upath','{}','{\"hashBucketNum\":\"4\"}',';id','public','owner',NULL,'')",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.partition_info AS SELECT \
             table_id, partition_desc, CAST(version AS INT) AS version, \
             'AppendCommit' AS commit_op, CAST(1 AS BIGINT) AS timestamp, snapshot, \
             '' AS expression, 'public' AS domain, false AS pinned \
             FROM (VALUES \
               ('t1','-5',1,'[\"{FIRST}\"]'), \
               ('t1','-5',2,'[\"{FIRST}\",\"{SECOND}\"]'), \
               ('t1','day=missing',1,'[\"{MISSING}\"]'), \
               ('t1','day=uncommitted',1,'[\"{UNCOMMITTED}\"]'), \
               ('t1','day=empty',1,'[]'), \
               ('t2','-5',1,'[\"{THIRD}\"]')) v(table_id, partition_desc, version, snapshot)"
        ))
        .await?
        .collect()
        .await?;
        let add = |path: &str, size: i64, cols: &str| serde_json::json!({"file_op":"add","path":path,"size":size,"file_exist_cols":cols});
        let del = |path: &str| serde_json::json!({"file_op":"del","path":path});
        let first = serde_json::json!([
            add("path/a_0000.parquet", 10, "id"),
            add("path/compactdir1/b_0001.parquet", 11, "id"),
        ]);
        let second = serde_json::json!([
            del("path/a_0000.parquet"),
            add("path/a_0000.parquet", 31, "id,updated"),
            add("path/c_0002.parquet", 12, "id"),
        ]);
        let third = serde_json::json!([add("upath/x_0003.parquet", 13, "id")]);
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT \
             table_id, partition_desc, commit_id, committed, CAST(ts AS BIGINT) AS timestamp, file_ops \
             FROM (VALUES \
               ('t1','-5','{FIRST}',true,10,'{first}'), \
               ('t1','-5','{SECOND}',true,20,'{second}'), \
               ('t1','day=uncommitted','{UNCOMMITTED}',false,30,'invalid until committed'), \
               ('t2','-5','{THIRD}',true,40,'{third}')) \
             v(table_id, partition_desc, commit_id, committed, ts, file_ops)"
        ))
        .await?
        .collect()
        .await?;

        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let snapshots = coordinator.scan_active_snapshots().await?;
        let keys: Vec<_> = snapshots
            .iter()
            .map(|s| {
                (
                    s.table().table_id.as_str(),
                    s.partition().partition_desc.as_str(),
                )
            })
            .collect();
        // Missing/uncommitted heads are gated out, the empty head produces no
        // snapshot, and the undecodable uncommitted file_ops never reaches
        // the decoder (the scan above succeeded).
        assert_eq!(keys, vec![("t1", "-5"), ("t2", "-5")]);

        // Equivalence with the per-partition oracle for the same head.
        let candidates = coordinator.scan_candidates().await?;
        let head = candidates
            .iter()
            .find(|p| p.table_id == "t1" && p.partition_desc == "-5")
            .expect("t1 head");
        let SnapshotLoad::Ready(oracle) = coordinator.load_snapshot(head).await? else {
            panic!("oracle snapshot should be complete");
        };
        let scanned = &snapshots[0];
        assert_eq!(scanned.active_files(), oracle.active_files());
        assert_eq!(scanned.partition(), oracle.partition());
        let actual: Vec<_> = scanned
            .active_files()
            .iter()
            .map(|f| {
                (
                    f.level,
                    f.file.path.as_str(),
                    f.file.bucket_id,
                    f.file.size,
                    f.file.modification_time,
                )
            })
            .collect();
        assert_eq!(
            actual,
            vec![
                (1, "path/compactdir1/b_0001.parquet", Some(1), 11, 10),
                (0, "path/a_0000.parquet", Some(0), 31, 20),
                (0, "path/c_0002.parquet", Some(2), 12, 20),
            ]
        );

        // Excluded namespaces filter inside the scan SQL.
        let excluded = CompactionCoordinator::new(
            ctx.clone(),
            DiscoveryConfig {
                excluded_namespaces: ["sales".to_string()].into_iter().collect(),
                ..Default::default()
            },
        );
        assert!(excluded.scan_active_snapshots().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_skips_partitions_with_invalid_buckets() -> Result<()> {
        let ctx = Arc::new(SessionContext::new());
        ctx.sql("CREATE SCHEMA lakesoul_meta")
            .await?
            .collect()
            .await?;
        ctx.sql(
            "CREATE TABLE lakesoul_meta.table_info (table_id VARCHAR, table_namespace VARCHAR, \
             table_name VARCHAR, table_path VARCHAR, table_schema VARCHAR, properties VARCHAR, \
             partitions VARCHAR, domain VARCHAR, creator VARCHAR, \
             table_schema_arrow_ipc BYTEA, table_schema_arrow_ipc_json_hash VARCHAR)",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(
            "INSERT INTO lakesoul_meta.table_info VALUES \
             ('t','sales','orders','path','{}','{\"hashBucketNum\":\"4\"}',';id','public','owner',NULL,'')",
        )
        .await?
        .collect()
        .await?;
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.partition_info AS SELECT 't' AS table_id, \
             partition_desc, CAST(1 AS INT) AS version, 'AppendCommit' AS commit_op, \
             CAST(1 AS BIGINT) AS timestamp, '[\"{FIRST}\"]' AS snapshot, \
             '' AS expression, 'public' AS domain, false AS pinned \
             FROM (VALUES ('-5'), ('day=bad')) v(partition_desc)"
        ))
        .await?
        .collect()
        .await?;
        let good = serde_json::json!([{"file_op":"add","path":"path/a_0000.parquet","size":1,"file_exist_cols":"id"}]);
        let bad = serde_json::json!([{"file_op":"add","path":"path/nobucket.parquet","size":1,"file_exist_cols":"id"}]);
        ctx.sql(&format!(
            "CREATE TABLE lakesoul_meta.data_commit_info AS SELECT 't' AS table_id, \
             partition_desc, '{FIRST}' AS commit_id, true AS committed, \
             CAST(1 AS BIGINT) AS timestamp, file_ops \
             FROM (VALUES ('-5','{good}'), ('day=bad','{bad}')) v(partition_desc, file_ops)"
        ))
        .await?
        .collect()
        .await?;

        let coordinator =
            CompactionCoordinator::new(ctx.clone(), DiscoveryConfig::default());
        let snapshots = coordinator.scan_active_snapshots().await?;
        let keys: Vec<_> = snapshots
            .iter()
            .map(|s| s.partition().partition_desc.as_str())
            .collect();
        assert_eq!(keys, vec!["-5"], "only the valid partition survives");

        // The legacy path reports the same partition as an error.
        let candidates = coordinator.scan_candidates().await?;
        let bad_head = candidates
            .iter()
            .find(|p| p.partition_desc == "day=bad")
            .expect("bad head");
        let error = coordinator.load_snapshot(bad_head).await.unwrap_err();
        assert!(
            error.to_string().contains("invalid compaction bucket"),
            "{error}"
        );
        Ok(())
    }
}
