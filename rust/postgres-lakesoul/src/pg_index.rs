// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL view of LakeSoul's vector and text indexes.
//!
//! LakeSoul identifies an index by `(kind, column)` and stores its PostgreSQL
//! name in the `{kind}_index_columns` table property.  This module keeps a
//! connection-local snapshot of those declarations and turns it into the
//! PostgreSQL catalog rows:
//!
//! * `pg_class` gains one `relkind = 'i'` relation per index;
//! * `pg_index` gains one row per index (the stock system rows are kept);
//! * `pg_indexes` lists the definitions;
//! * `pg_get_indexdef(oid)` resolves the same entries.
//!
//! Declarations created by Spark, Flink or the Python SDK carry no name; they
//! are reported under PostgreSQL's default `<table>_<column>_idx` name.  The
//! snapshot is refreshed at start-up, after local index DDL and after a
//! transaction that changed table definitions, so a peer's index becomes
//! visible at the same time a peer's comment does.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int16Array, Int32Array, RecordBatch,
    StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::{MemTable, TableType};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use lakesoul_common::IndexKind;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_datafusion::text_index::parse_text_index_from_table_properties;
use lakesoul_datafusion::vector_index::{
    parse_vector_index_from_table_properties, vector_index_available,
};
use lakesoul_metadata::{MetaDataClientRef, pg_schema_of};
use lakesoul_metadata_proto::entity::TableInfo;
use parking_lot::RwLock;

use crate::catalog_compat::reflection::IndexOperatorClass;
use crate::catalog_compat::{catalog_table, relation_oids};

const PG_CATALOG: &str = "pg_catalog";
/// Synthetic index OIDs start here; the pinned catalog hands out table OIDs
/// from 16384 upwards, so the ranges cannot meet in practice.
const INDEX_OID_BASE: i32 = 1_000_000_000;
const INDEX_OID_RANGE: u32 = 1_000_000_000;

/// One PostgreSQL-visible index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    pub schema: String,
    pub table: String,
    pub kind: IndexKind,
    pub column: String,
    /// Effective name: the stored name, or the default for unnamed
    /// declarations.
    pub name: String,
    /// The name stored in the declaration, if any.
    pub explicit_name: Option<String>,
    /// 1-based ordinal of `column` in the table schema, as `pg_attribute`
    /// reports it; 0 when the schema could not be resolved.
    pub attnum: i16,
    pub oid: i32,
    /// Vector indexes report whether the physical index has been built.
    pub available: bool,
    /// `None` for a stored metric `CREATE INDEX` has no operator class for.
    pub operator_class: Option<IndexOperatorClass>,
}

impl IndexEntry {
    pub(crate) fn definition(&self) -> String {
        let access_method = match self.kind {
            IndexKind::Vector => "hnsw",
            IndexKind::Text => "gin",
        };
        let mut column = quote_ident(&self.column);
        if let Some(class) = self.operator_class.filter(|class| !class.is_default()) {
            column.push(' ');
            column.push_str(class.name());
        }
        format!(
            "CREATE INDEX {} ON {}.{} USING {access_method} ({column})",
            quote_ident(&self.name),
            quote_ident(&self.schema),
            quote_ident(&self.table),
        )
    }

    pub(crate) fn indexdef(&self) -> String {
        self.definition()
    }
}

fn quote_ident(name: &str) -> String {
    let mut quoted = String::with_capacity(name.len() + 2);
    quoted.push('"');
    for ch in name.chars() {
        if ch == '"' {
            quoted.push('"');
        }
        quoted.push(ch);
    }
    quoted.push('"');
    quoted
}

/// Session-local snapshot of the index declarations of one database.
pub(crate) struct PgIndexCatalog {
    client: MetaDataClientRef,
    database: String,
    /// Raw declarations keyed by `(schema, table)`, before effective names
    /// and OIDs are assigned.
    relations: RwLock<BTreeMap<(String, String), Vec<IndexEntry>>>,
    /// Effective entries keyed by `(schema, index name)`.
    by_name: RwLock<BTreeMap<(String, String), IndexEntry>>,
    /// Effective entries keyed by the synthetic OID.
    by_oid: RwLock<BTreeMap<i32, IndexEntry>>,
    /// `(schema, name)` of every relation the latest `pg_class` read reported,
    /// for functions that take a relation OID.
    relation_names: RwLock<HashMap<i32, (String, String)>>,
}

impl std::fmt::Debug for PgIndexCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PgIndexCatalog")
            .field("database", &self.database)
            .field("indexes", &self.by_name.read().keys())
            .finish_non_exhaustive()
    }
}

impl PgIndexCatalog {
    pub(crate) fn new(client: MetaDataClientRef, database: impl Into<String>) -> Self {
        Self {
            client,
            database: database.into(),
            relations: RwLock::new(BTreeMap::new()),
            by_name: RwLock::new(BTreeMap::new()),
            by_oid: RwLock::new(BTreeMap::new()),
            relation_names: RwLock::new(HashMap::new()),
        }
    }

    /// Reload every table's index declarations from metadata.
    pub(crate) async fn refresh(&self) -> lakesoul_metadata::Result<()> {
        let tables = self
            .client
            .list_table_infos_by_namespace(&self.database)
            .await?;
        self.replace_tables(&tables);
        Ok(())
    }

    /// Seed the catalog from the table infos a session already loads at
    /// start-up.
    pub(crate) fn replace_tables(&self, tables: &[TableInfo]) {
        let relations = build_relations(tables);
        *self.relations.write() = relations;
        self.rebuild_maps();
    }

    pub(crate) fn upsert_table(&self, table: &TableInfo) {
        let key = (pg_schema_of(table).to_string(), table.table_name.clone());
        let entries = entries_for_table(table);
        let mut relations = self.relations.write();
        if entries.is_empty() {
            relations.remove(&key);
        } else {
            relations.insert(key, entries);
        }
        drop(relations);
        self.rebuild_maps();
    }

    pub(crate) fn remove_relation(&self, schema: &str, table: &str) {
        self.relations
            .write()
            .remove(&(schema.to_string(), table.to_string()));
        self.rebuild_maps();
    }

    fn rebuild_maps(&self) {
        let relations = self.relations.read();
        let (by_name, by_oid) = effective_entries(&relations);
        drop(relations);
        *self.by_name.write() = by_name;
        *self.by_oid.write() = by_oid;
    }

    pub(crate) fn entries(&self) -> Vec<IndexEntry> {
        let mut entries: Vec<IndexEntry> =
            self.by_name.read().values().cloned().collect();
        entries.sort_by(|left, right| {
            (&left.schema, &left.name).cmp(&(&right.schema, &right.name))
        });
        entries
    }

    pub(crate) fn lookup(&self, schema: &str, name: &str) -> Option<IndexEntry> {
        self.by_name
            .read()
            .get(&(schema.to_string(), name.to_string()))
            .cloned()
    }

    pub(crate) fn by_oid(&self, oid: i32) -> Option<IndexEntry> {
        self.by_oid.read().get(&oid).cloned()
    }

    /// Remember the OIDs of the relations this connection can see.
    pub(crate) fn record_relations<'a>(
        &self,
        relations: impl Iterator<Item = (i32, &'a (String, String))>,
    ) {
        *self.relation_names.write() = relations
            .map(|(oid, relation)| (oid, relation.clone()))
            .collect();
    }

    /// The `(schema, name)` of a table, view or index OID.
    pub(crate) fn relation_name(&self, oid: i32) -> Option<(String, String)> {
        self.by_oid(oid)
            .map(|entry| (entry.schema, entry.name))
            .or_else(|| self.relation_names.read().get(&oid).cloned())
    }

    pub(crate) fn name_in_use(&self, schema: &str, name: &str) -> bool {
        self.by_name
            .read()
            .contains_key(&(schema.to_string(), name.to_string()))
    }
}

fn entries_for_table(table: &TableInfo) -> Vec<IndexEntry> {
    let schema_name = pg_schema_of(table).to_string();
    let arrow_schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )
    .ok();
    let mut entries = Vec::new();
    if let Ok(configs) = parse_vector_index_from_table_properties(&table.properties) {
        let available = vector_index_available(&table.properties);
        for config in configs {
            entries.push(IndexEntry {
                schema: schema_name.clone(),
                table: table.table_name.clone(),
                kind: IndexKind::Vector,
                column: config.column.clone(),
                name: String::new(),
                explicit_name: config
                    .name
                    .filter(|name| valid_index_name(name))
                    .map(|name| name.to_ascii_lowercase()),
                attnum: attnum(arrow_schema.as_ref(), &config.column),
                oid: 0,
                available,
                operator_class: IndexOperatorClass::of_metric(&config.params.metric),
            });
        }
    } else {
        tracing::warn!(
            table = %table.table_name,
            "could not parse vector_index_columns for the PostgreSQL index catalog"
        );
    }
    if let Ok(configs) = parse_text_index_from_table_properties(&table.properties) {
        for config in configs {
            entries.push(IndexEntry {
                schema: schema_name.clone(),
                table: table.table_name.clone(),
                kind: IndexKind::Text,
                column: config.column.clone(),
                name: String::new(),
                explicit_name: config
                    .name
                    .filter(|name| valid_index_name(name))
                    .map(|name| name.to_ascii_lowercase()),
                attnum: attnum(arrow_schema.as_ref(), &config.column),
                oid: 0,
                available: true,
                operator_class: Some(IndexOperatorClass::Text),
            });
        }
    } else {
        tracing::warn!(
            table = %table.table_name,
            "could not parse text_index_columns for the PostgreSQL index catalog"
        );
    }
    // A property may name the same column twice; the last declaration wins,
    // matching the merge behaviour of declare_*_for_table.
    let mut dedup: BTreeMap<(String, String), IndexEntry> = BTreeMap::new();
    for entry in entries {
        dedup.insert(
            (entry.kind.as_str().to_string(), entry.column.clone()),
            entry,
        );
    }
    dedup.into_values().collect()
}

fn attnum(schema: Option<&Schema>, column: &str) -> i16 {
    schema
        .and_then(|schema| schema.index_of(column).ok())
        .and_then(|index| i16::try_from(index + 1).ok())
        .unwrap_or(0)
}

fn valid_index_name(name: &str) -> bool {
    !name.is_empty() && !name.contains('.') && !name.chars().any(|ch| ch.is_control())
}

fn build_relations(tables: &[TableInfo]) -> BTreeMap<(String, String), Vec<IndexEntry>> {
    let mut relations = BTreeMap::new();
    for table in tables {
        let entries = entries_for_table(table);
        if !entries.is_empty() {
            relations.insert(
                (pg_schema_of(table).to_string(), table.table_name.clone()),
                entries,
            );
        }
    }
    relations
}

/// Assign effective names and synthetic OIDs for every schema.
fn effective_entries(
    relations: &BTreeMap<(String, String), Vec<IndexEntry>>,
) -> (
    BTreeMap<(String, String), IndexEntry>,
    BTreeMap<i32, IndexEntry>,
) {
    let mut per_schema: BTreeMap<&str, Vec<IndexEntry>> = BTreeMap::new();
    for entries in relations.values() {
        for entry in entries {
            per_schema
                .entry(entry.schema.as_str())
                .or_default()
                .push(entry.clone());
        }
    }
    let mut all = Vec::new();
    for (_schema, mut entries) in per_schema {
        entries.sort_by(|left, right| {
            (&left.table, left.kind.as_str(), &left.column).cmp(&(
                &right.table,
                right.kind.as_str(),
                &right.column,
            ))
        });
        let mut used: BTreeSet<String> = entries
            .iter()
            .filter_map(|entry| entry.explicit_name.clone())
            .collect();
        let mut assigned: BTreeSet<String> = BTreeSet::new();
        // Explicit names first: they are the names users asked for.
        for entry in entries
            .iter_mut()
            .filter(|entry| entry.explicit_name.is_some())
        {
            let explicit = entry.explicit_name.clone().unwrap_or_default();
            let mut name = explicit.clone();
            if assigned.contains(&name) {
                let mut suffix = 1u32;
                loop {
                    let candidate = format!("{explicit}_{suffix}");
                    if !used.contains(&candidate) && !assigned.contains(&candidate) {
                        name = candidate;
                        break;
                    }
                    suffix += 1;
                }
            }
            assigned.insert(name.clone());
            entry.name = name;
        }
        // Unnamed declarations use PostgreSQL's default index name.
        for entry in entries
            .iter_mut()
            .filter(|entry| entry.explicit_name.is_none())
        {
            let base = format!(
                "{}_{}_idx",
                entry.table.to_ascii_lowercase(),
                entry.column.to_ascii_lowercase()
            );
            let mut name = base.clone();
            let mut suffix = 1u32;
            while used.contains(&name) || assigned.contains(&name) {
                name = format!("{base}_{suffix}");
                suffix += 1;
            }
            assigned.insert(name.clone());
            entry.name = name;
        }
        used.extend(assigned);
        all.extend(entries);
    }
    all.sort_by(|left, right| {
        (&left.schema, &left.name).cmp(&(&right.schema, &right.name))
    });
    let mut used_oids = BTreeSet::new();
    let mut by_name = BTreeMap::new();
    let mut by_oid = BTreeMap::new();
    for mut entry in all {
        let mut oid = index_oid(&entry.schema, &entry.name);
        while used_oids.contains(&oid) {
            oid = if oid + 1 >= INDEX_OID_BASE + INDEX_OID_RANGE as i32 {
                INDEX_OID_BASE
            } else {
                oid + 1
            };
        }
        used_oids.insert(oid);
        entry.oid = oid;
        by_name.insert((entry.schema.clone(), entry.name.clone()), entry.clone());
        by_oid.insert(oid, entry);
    }
    (by_name, by_oid)
}

fn index_oid(schema: &str, name: &str) -> i32 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in schema.bytes().chain(std::iter::once(0)).chain(name.bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    INDEX_OID_BASE + (hash % u64::from(INDEX_OID_RANGE)) as i32
}

/// `pg_class` with one synthetic `relkind = 'i'` row per index and
/// `relhasindex = true` on the owning tables.
pub(crate) struct PgClassWithIndexes {
    class: Arc<dyn TableProvider>,
    indexes: Arc<PgIndexCatalog>,
}

impl std::fmt::Debug for PgClassWithIndexes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PgClassWithIndexes")
            .finish_non_exhaustive()
    }
}

impl PgClassWithIndexes {
    pub(crate) fn new(
        class: Arc<dyn TableProvider>,
        indexes: Arc<PgIndexCatalog>,
    ) -> Self {
        Self { class, indexes }
    }
}

#[async_trait::async_trait]
impl TableProvider for PgClassWithIndexes {
    fn schema(&self) -> SchemaRef {
        self.class.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let schema = self.class.schema();
        let class_plan = self.class.scan(state, None, &[], None).await?;
        let mut class_batches = collect(class_plan, state.task_ctx()).await?;
        let namespace_plan = catalog_table(state, PG_CATALOG, "pg_namespace")
            .await?
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "relation \"pg_namespace\" does not exist".to_string(),
                )
            })?
            .scan(state, None, &[], None)
            .await?;
        let namespace_batches = collect(namespace_plan, state.task_ctx()).await?;
        let namespace_names = namespace_names(&namespace_batches)?;

        let entries = self.indexes.entries();
        let mut table_oids: HashMap<(String, String), (i32, i32)> = HashMap::new();
        let name_index = schema.index_of("relname").ok();
        let oid_index = schema.index_of("oid").ok();
        let namespace_index = schema.index_of("relnamespace").ok();
        if let (Some(name_index), Some(oid_index), Some(namespace_index)) =
            (name_index, oid_index, namespace_index)
        {
            for batch in &class_batches {
                let names = batch
                    .column(name_index)
                    .as_any()
                    .downcast_ref::<StringArray>();
                let oids = batch
                    .column(oid_index)
                    .as_any()
                    .downcast_ref::<Int32Array>();
                let namespaces = batch
                    .column(namespace_index)
                    .as_any()
                    .downcast_ref::<Int32Array>();
                let (Some(names), Some(oids), Some(namespaces)) =
                    (names, oids, namespaces)
                else {
                    continue;
                };
                for row in 0..batch.num_rows() {
                    let namespace = namespaces.value(row);
                    let Some(schema_name) = namespace_names.get(&namespace) else {
                        continue;
                    };
                    table_oids.insert(
                        (schema_name.clone(), names.value(row).to_string()),
                        (oids.value(row), namespace),
                    );
                }
            }
        }

        self.indexes.record_relations(
            table_oids
                .iter()
                .map(|(relation, (oid, _))| (*oid, relation)),
        );

        // Mark tables that own an index.
        let mut indexed_tables: BTreeSet<(String, String)> = BTreeSet::new();
        for entry in &entries {
            indexed_tables.insert((entry.schema.clone(), entry.table.clone()));
        }
        if let (Some(name_index), Some(namespace_index), Some(has_index)) = (
            schema.index_of("relname").ok(),
            schema.index_of("relnamespace").ok(),
            schema.index_of("relhasindex").ok(),
        ) {
            for batch in &mut class_batches {
                let Some(names) = batch
                    .column(name_index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                else {
                    continue;
                };
                let Some(namespaces) = batch
                    .column(namespace_index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                else {
                    continue;
                };
                let existing = batch
                    .column(has_index)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .cloned();
                let values: Vec<bool> = (0..batch.num_rows())
                    .map(|row| {
                        let namespace = namespaces.value(row);
                        let schema_name = namespace_names.get(&namespace);
                        let has_entry = schema_name.is_some_and(|schema_name| {
                            indexed_tables.contains(&(
                                schema_name.clone(),
                                names.value(row).to_string(),
                            ))
                        });
                        has_entry
                            || existing.as_ref().is_some_and(|array| array.value(row))
                    })
                    .collect();
                let columns: Vec<ArrayRef> = batch
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        if index == has_index {
                            Arc::new(BooleanArray::from(values.clone())) as ArrayRef
                        } else {
                            Arc::clone(column)
                        }
                    })
                    .collect();
                *batch = RecordBatch::try_new(schema.clone(), columns)?;
            }
        }

        if !entries.is_empty() {
            let rows: Vec<(IndexEntry, i32, i32)> = entries
                .iter()
                .filter_map(|entry| {
                    table_oids
                        .get(&(entry.schema.clone(), entry.table.clone()))
                        .map(|(table_oid, namespace_oid)| {
                            (entry.clone(), *table_oid, *namespace_oid)
                        })
                })
                .collect();
            if !rows.is_empty() {
                class_batches.push(index_class_batch(&schema, &rows)?);
            }
        }
        let table = MemTable::try_new(schema, vec![class_batches])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `pg_index` with the stock system rows plus one row per LakeSoul index.
pub(crate) struct PgIndexTable {
    stock: Arc<dyn TableProvider>,
    indexes: Arc<PgIndexCatalog>,
}

impl std::fmt::Debug for PgIndexTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PgIndexTable")
            .finish_non_exhaustive()
    }
}

impl PgIndexTable {
    pub(crate) fn new(
        stock: Arc<dyn TableProvider>,
        indexes: Arc<PgIndexCatalog>,
    ) -> Self {
        Self { stock, indexes }
    }
}

#[async_trait::async_trait]
impl TableProvider for PgIndexTable {
    fn schema(&self) -> SchemaRef {
        self.stock.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let schema = self.stock.schema();
        let stock_plan = self.stock.scan(state, None, &[], None).await?;
        let mut batches = collect(stock_plan, state.task_ctx()).await?;
        let entries = self.indexes.entries();
        let table_oids = if entries.is_empty() {
            HashMap::new()
        } else {
            relation_oids(state).await?
        };
        let rows: Vec<(IndexEntry, i32)> = entries
            .into_iter()
            .filter_map(|entry| {
                table_oids
                    .get(&(entry.schema.clone(), entry.table.clone()))
                    .map(|oid| (entry, *oid))
            })
            .collect();
        if !rows.is_empty() {
            batches.push(index_rows_batch(&schema, &rows)?);
        }
        let table = MemTable::try_new(schema, vec![batches])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `pg_indexes` (PostgreSQL 14 shape).
pub(crate) struct PgIndexesTable {
    indexes: Arc<PgIndexCatalog>,
}

impl std::fmt::Debug for PgIndexesTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PgIndexesTable")
            .finish_non_exhaustive()
    }
}

impl PgIndexesTable {
    pub(crate) fn new(indexes: Arc<PgIndexCatalog>) -> Self {
        Self { indexes }
    }
}

fn pg_indexes_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("schemaname", DataType::Utf8, true),
        Field::new("tablename", DataType::Utf8, true),
        Field::new("indexname", DataType::Utf8, true),
        Field::new("tablespace", DataType::Utf8, true),
        Field::new("indexdef", DataType::Utf8, true),
    ]))
}

#[async_trait::async_trait]
impl TableProvider for PgIndexesTable {
    fn schema(&self) -> SchemaRef {
        pg_indexes_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let entries = self.indexes.entries();
        let batch = RecordBatch::try_new(
            pg_indexes_schema(),
            vec![
                Arc::new(StringArray::from(
                    entries
                        .iter()
                        .map(|entry| Some(entry.schema.clone()))
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    entries
                        .iter()
                        .map(|entry| Some(entry.table.clone()))
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    entries
                        .iter()
                        .map(|entry| Some(entry.name.clone()))
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec![None::<String>; entries.len()])),
                Arc::new(StringArray::from(
                    entries
                        .iter()
                        .map(|entry| Some(entry.indexdef()))
                        .collect::<Vec<_>>(),
                )),
            ],
        )?;
        let table = MemTable::try_new(self.schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

/// `pg_get_indexdef(oid[, column_no[, pretty]])` backed by the catalog.
#[derive(Debug)]
pub(crate) struct PgGetIndexDef {
    indexes: Arc<PgIndexCatalog>,
}

impl PgGetIndexDef {
    pub(crate) fn new(indexes: Arc<PgIndexCatalog>) -> Self {
        Self { indexes }
    }
}

impl PartialEq for PgGetIndexDef {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.indexes, &other.indexes)
    }
}

impl Eq for PgGetIndexDef {}

impl std::hash::Hash for PgGetIndexDef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.indexes).hash(state);
    }
}

impl ScalarUDFImpl for PgGetIndexDef {
    fn name(&self) -> &str {
        "pg_get_indexdef"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::variadic_any(Volatility::Stable));
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.is_empty() {
            return Err(DataFusionError::Plan(
                "pg_get_indexdef requires an index OID".to_string(),
            ));
        }
        let oid_values = args.args[0].clone().into_array(args.number_rows)?;
        let column_values = args
            .args
            .get(1)
            .map(|value| value.clone().into_array(args.number_rows))
            .transpose()?;
        let mut builder = datafusion::arrow::array::StringBuilder::new();
        for row in 0..args.number_rows {
            let oid = array_i64(&oid_values, row);
            let column_no = column_values
                .as_ref()
                .and_then(|values| array_i64(values, row))
                .unwrap_or(0);
            let Some(entry) = oid
                .and_then(|oid| i32::try_from(oid).ok())
                .and_then(|oid| self.indexes.by_oid(oid))
            else {
                builder.append_null();
                continue;
            };
            if column_no > 0 {
                builder.append_value(&entry.column);
            } else {
                builder.append_value(entry.definition());
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

fn array_i64(array: &ArrayRef, row: usize) -> Option<i64> {
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        (!values.is_null(row)).then(|| i64::from(values.value(row)))
    } else if let Some(values) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
    {
        (!values.is_null(row)).then(|| values.value(row))
    } else {
        None
    }
}

pub(crate) fn namespace_names(batches: &[RecordBatch]) -> DFResult<HashMap<i32, String>> {
    let mut names = HashMap::new();
    for batch in batches {
        let schema = batch.schema();
        let (Ok(oid_index), Ok(name_index)) =
            (schema.index_of("oid"), schema.index_of("nspname"))
        else {
            continue;
        };
        let Some(oids) = batch
            .column(oid_index)
            .as_any()
            .downcast_ref::<Int32Array>()
        else {
            continue;
        };
        let Some(values) = batch
            .column(name_index)
            .as_any()
            .downcast_ref::<StringArray>()
        else {
            continue;
        };
        for row in 0..batch.num_rows() {
            if !oids.is_null(row) && !values.is_null(row) {
                names.insert(oids.value(row), values.value(row).to_string());
            }
        }
    }
    Ok(names)
}

fn index_class_batch(
    schema: &Schema,
    rows: &[(IndexEntry, i32, i32)],
) -> DFResult<RecordBatch> {
    let arrays = schema
        .fields()
        .iter()
        .map(|field| index_class_array(field, rows))
        .collect::<DFResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(schema.clone()), arrays)?)
}

fn index_class_array(
    field: &Field,
    rows: &[(IndexEntry, i32, i32)],
) -> DFResult<ArrayRef> {
    let len = rows.len();
    Ok(match field.name().as_str() {
        "oid" => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|(entry, _, _)| entry.oid),
        )),
        "relname" => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(entry, _, _)| entry.name.clone()),
        )),
        "relnamespace" => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|(_, _, namespace)| *namespace),
        )),
        "relfilenode" => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|(entry, _, _)| entry.oid),
        )),
        "relkind" => Arc::new(StringArray::from(vec![Some("i".to_string()); len])),
        "relam" => Arc::new(Int32Array::from_iter_values(rows.iter().map(
            |(entry, _, _)| match entry.kind {
                IndexKind::Vector => IndexOperatorClass::VectorL2.access_method(),
                IndexKind::Text => IndexOperatorClass::Text.access_method(),
            },
        ))),
        "relnatts" => Arc::new(Int16Array::from(vec![1i16; len])),
        "relpersistence" => Arc::new(StringArray::from(vec![Some("p".to_string()); len])),
        "relreplident" => Arc::new(StringArray::from(vec![Some("d".to_string()); len])),
        "relispopulated" => Arc::new(BooleanArray::from(vec![true; len])),
        "relhasindex" => Arc::new(BooleanArray::from(vec![false; len])),
        _ => default_array(field, len)?,
    })
}

fn index_rows_batch(
    schema: &Schema,
    rows: &[(IndexEntry, i32)],
) -> DFResult<RecordBatch> {
    let arrays = schema
        .fields()
        .iter()
        .map(|field| index_row_array(field, rows))
        .collect::<DFResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(schema.clone()), arrays)?)
}

fn index_row_array(field: &Field, rows: &[(IndexEntry, i32)]) -> DFResult<ArrayRef> {
    let len = rows.len();
    Ok(match field.name().as_str() {
        "indexrelid" => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|(entry, _)| entry.oid),
        )),
        "indrelid" => Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|(_, table_oid)| *table_oid),
        )),
        "indnatts" | "indnkeyatts" => Arc::new(Int16Array::from(vec![1i16; len])),
        "indisunique"
        | "indnullsnotdistinct"
        | "indisprimary"
        | "indisexclusion"
        | "indisclustered"
        | "indisreplident" => Arc::new(BooleanArray::from(vec![false; len])),
        "indimmediate" | "indcheckxmin" | "indisready" | "indislive" => {
            Arc::new(BooleanArray::from(vec![true; len]))
        }
        "indisvalid" => Arc::new(BooleanArray::from_iter(
            rows.iter().map(|(entry, _)| entry.available),
        )),
        "indkey" => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(entry, _)| entry.attnum.to_string()),
        )),
        "indclass" => Arc::new(StringArray::from_iter_values(rows.iter().map(
            |(entry, _)| {
                entry
                    .operator_class
                    .map_or(0, IndexOperatorClass::oid)
                    .to_string()
            },
        ))),
        "indcollation" | "indoption" => {
            Arc::new(StringArray::from(vec![Some("0".to_string()); len]))
        }
        _ => default_array(field, len)?,
    })
}

pub(crate) fn default_array(field: &Field, len: usize) -> DFResult<ArrayRef> {
    let nullable = field.is_nullable();
    Ok(match field.data_type() {
        DataType::Boolean => Arc::new(BooleanArray::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(false) })
                .collect::<Vec<_>>(),
        )),
        DataType::Int16 => Arc::new(Int16Array::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(0i16) })
                .collect::<Vec<_>>(),
        )),
        DataType::Int32 => Arc::new(Int32Array::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(0i32) })
                .collect::<Vec<_>>(),
        )),
        DataType::Int64 => Arc::new(datafusion::arrow::array::Int64Array::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(0i64) })
                .collect::<Vec<_>>(),
        )),
        DataType::Float64 => Arc::new(Float64Array::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(0.0f64) })
                .collect::<Vec<_>>(),
        )),
        DataType::Utf8 => Arc::new(StringArray::from(
            (0..len)
                .map(|_| if nullable { None } else { Some(String::new()) })
                .collect::<Vec<_>>(),
        )),
        other => {
            return Err(DataFusionError::Internal(format!(
                "unsupported pg_catalog column type {other} for \"{}\"",
                field.name()
            )));
        }
    })
}

/// Session-config extension carrying the connection's index catalog.
#[derive(Debug, Clone)]
pub struct PgIndexCatalogExtension(pub Arc<PgIndexCatalog>);

/// The connection's index catalog, when one is installed.
pub(crate) fn index_catalog(context: &SessionContext) -> Option<Arc<PgIndexCatalog>> {
    context
        .state()
        .config()
        .get_extension::<PgIndexCatalogExtension>()
        .map(|catalog| Arc::clone(&catalog.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(table: &str, column: &str, name: Option<&str>) -> IndexEntry {
        IndexEntry {
            schema: "public".to_string(),
            table: table.to_string(),
            kind: IndexKind::Vector,
            column: column.to_string(),
            name: String::new(),
            explicit_name: name.map(str::to_string),
            attnum: 1,
            oid: 0,
            available: true,
            operator_class: Some(IndexOperatorClass::VectorL2),
        }
    }

    #[test]
    fn default_names_follow_postgres_and_avoid_explicit_ones() {
        let mut relations = BTreeMap::new();
        relations.insert(
            ("public".to_string(), "docs".to_string()),
            vec![
                entry("docs", "embedding", Some("docs_body_idx")),
                entry("docs", "body", None),
            ],
        );
        let (by_name, _) = effective_entries(&relations);
        assert!(
            by_name.contains_key(&("public".to_string(), "docs_body_idx".to_string()))
        );
        assert!(
            by_name.keys().any(|(_, name)| name == "docs_body_idx_1"),
            "the default name must move aside for the explicit one: {:?}",
            by_name.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn oids_are_positive_and_stable() {
        let first = index_oid("public", "docs_embedding_idx");
        assert!(first >= INDEX_OID_BASE);
        assert_eq!(first, index_oid("public", "docs_embedding_idx"));
        assert_ne!(first, index_oid("public", "docs_body_idx"));
        assert_ne!(first, index_oid("marts", "docs_embedding_idx"));
    }

    #[test]
    fn definitions_quote_identifiers() {
        let mut item = entry("docs", "embedding", Some("docs_vec"));
        item.name = "docs_vec".to_string();
        assert_eq!(
            item.definition(),
            "CREATE INDEX \"docs_vec\" ON \"public\".\"docs\" USING hnsw (\"embedding\")"
        );
    }
}
