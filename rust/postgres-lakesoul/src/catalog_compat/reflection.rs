// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Catalog facts that schema-reflection clients join on.
//!
//! The stock catalog has no key constraints for LakeSoul tables, reports the
//! nullability of the read schema, and keeps PostgreSQL's vector columns
//! (`int2vector`, `oidvector`, `int2[]`) as text. This module adds:
//!
//! * a `pg_constraint` row per primary key, and the `pg_index` row its
//!   `conindid` points at;
//! * `attnotnull` from the declared schema, which is what writes enforce;
//! * `pg_am`/`pg_opclass` rows for the index methods `CREATE INDEX` accepts;
//! * `unnest`/`generate_subscripts` over the text vector columns, and
//!   `LIKE ... ESCAPE` in catalog queries;
//! * `pg_table_is_visible` resolved through `search_path`.
//!
//! Every row is derived from a relation the connection's own catalog resolves,
//! so a table hidden by domain or RBAC rules contributes nothing.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Int32Array, Int32Builder,
    ListBuilder, RecordBatch, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, Statement, Value, VisitMut, VisitorMut,
    visit_relations,
};
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider;

use super::{INFORMATION_SCHEMA, PG_CATALOG, catalog_table, relation_oids};
use crate::pg_index::{PgIndexCatalog, default_array, namespace_names};
use crate::search_path::{IndexLookup, SearchPathHandle, SearchPathResolver};

/// OIDs derived from the table's own OID. Synthetic secondary-index OIDs end
/// below this range.
const PRIMARY_KEY_INDEX_OID_BASE: i32 = 2_000_000_000;
const PRIMARY_KEY_CONSTRAINT_OID_BASE: i32 = 2_070_000_000;
const PRIMARY_KEY_OID_RANGE: i32 = 70_000_000;

const VECTOR_ELEMENTS: &str = "lakesoul_vector_elements";
const VECTOR_SUBSCRIPTS: &str = "lakesoul_vector_subscripts";

/// The declared key and NOT NULL columns of one visible LakeSoul table.
struct TableFacts {
    oid: i32,
    namespace_oid: i32,
    table: String,
    /// `pg_attribute.attnum` of every primary-key column, in key order.
    primary_key: Vec<i16>,
    not_null: HashSet<String>,
}

impl TableFacts {
    fn key_oid(&self, base: i32) -> DFResult<i32> {
        if !(0..PRIMARY_KEY_OID_RANGE).contains(&self.oid) {
            return Err(DataFusionError::Execution(format!(
                "relation OID {} is outside the range reserved for key OIDs",
                self.oid
            )));
        }
        Ok(base + self.oid)
    }
}

async fn table_facts(state: &dyn Session) -> DFResult<Vec<TableFacts>> {
    let namespaces = namespace_oids(state).await?;
    let mut facts = Vec::new();
    for ((schema, table), oid) in relation_oids(state).await? {
        if schema == PG_CATALOG || schema == INFORMATION_SCHEMA {
            continue;
        }
        let Some(namespace_oid) = namespaces.get(&schema).copied() else {
            continue;
        };
        let Some(provider) = catalog_table(state, &schema, &table).await? else {
            continue;
        };
        let provider: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            continue;
        };
        let info = provider.table_info();
        let declared = schema_from_table_info_metadata(
            &info.table_schema,
            &info.table_schema_arrow_ipc,
            &info.table_schema_arrow_ipc_json_hash,
        )
        .map_err(|error| DataFusionError::External(error.to_string().into()))?;
        facts.push(TableFacts {
            oid,
            namespace_oid,
            primary_key: attnums(&provider.schema(), provider.primary_key_columns()),
            not_null: declared
                .fields()
                .iter()
                .filter(|field| !field.is_nullable())
                .map(|field| field.name().clone())
                .collect(),
            table,
        });
    }
    facts.sort_by_key(|facts| facts.oid);
    Ok(facts)
}

async fn namespace_oids(state: &dyn Session) -> DFResult<HashMap<String, i32>> {
    let Some(namespaces) = catalog_table(state, PG_CATALOG, "pg_namespace").await? else {
        return Ok(HashMap::new());
    };
    let plan = namespaces.scan(state, None, &[], None).await?;
    let batches = collect(plan, state.task_ctx()).await?;
    Ok(namespace_names(&batches)?
        .into_iter()
        .map(|(oid, name)| (name, oid))
        .collect())
}

/// The attribute numbers of `columns`, or none when one of them is not part of
/// the visible schema: a partial key would describe a different constraint.
fn attnums(schema: &Schema, columns: &[String]) -> Vec<i16> {
    columns
        .iter()
        .map(|column| i16::try_from(schema.index_of(column).ok()? + 1).ok())
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

/// Rows appended to, or columns replaced in, a stock catalog relation.
#[derive(Debug, Clone, Copy)]
pub(super) enum CatalogOverlay {
    /// `pg_constraint`: one row per primary key.
    KeyConstraints,
    /// `pg_index`: the key vector of every primary key.
    ///
    /// LakeSoul enforces keys without an index relation, so `pg_class` has no
    /// row for these OIDs and index listings, which join it, stay unchanged.
    KeyIndexes,
    /// `pg_attribute.attnotnull` from the declared schema.
    DeclaredNotNull,
    /// `pg_am`: the `hnsw` access method.
    AccessMethods,
    /// `pg_opclass`: the operator classes of LakeSoul's index methods.
    OperatorClasses,
}

/// A stock catalog relation with one [`CatalogOverlay`] applied.
#[derive(Debug)]
pub(super) struct OverlaidCatalogTable {
    stock: Arc<dyn TableProvider>,
    overlay: CatalogOverlay,
}

impl OverlaidCatalogTable {
    pub(super) fn new(stock: Arc<dyn TableProvider>, overlay: CatalogOverlay) -> Self {
        Self { stock, overlay }
    }
}

#[async_trait]
impl TableProvider for OverlaidCatalogTable {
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
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let schema = self.stock.schema();
        let stock = self.stock.scan(state, None, &[], None).await?;
        let mut batches = collect(stock, state.task_ctx()).await?;
        match self.overlay {
            CatalogOverlay::KeyConstraints => {
                let keys = primary_keys(state).await?;
                batches.push(rows(&schema, &keys, constraint_column)?);
            }
            CatalogOverlay::KeyIndexes => {
                let keys = primary_keys(state).await?;
                batches.push(rows(&schema, &keys, key_index_column)?);
            }
            CatalogOverlay::DeclaredNotNull
                if projection.is_none_or(|columns| {
                    columns
                        .iter()
                        .any(|column| schema.field(*column).name() == "attnotnull")
                }) =>
            {
                let not_null = table_facts(state)
                    .await?
                    .into_iter()
                    .map(|facts| (facts.oid, facts.not_null))
                    .collect();
                batches = batches
                    .iter()
                    .map(|batch| declare_not_null(batch, &not_null))
                    .collect::<DFResult<_>>()?;
            }
            // Nothing to declare: the query does not read `attnotnull`.
            CatalogOverlay::DeclaredNotNull => {}
            CatalogOverlay::AccessMethods => {
                batches.push(rows(&schema, &[HNSW_ACCESS_METHOD], access_method_column)?);
            }
            CatalogOverlay::OperatorClasses => {
                batches.push(rows(
                    &schema,
                    &IndexOperatorClass::ALL,
                    operator_class_column,
                )?);
            }
        }
        MemTable::try_new(schema, vec![batches])?
            .scan(state, projection, filters, limit)
            .await
    }
}

async fn primary_keys(state: &dyn Session) -> DFResult<Vec<TableFacts>> {
    let mut facts = table_facts(state).await?;
    facts.retain(|facts| !facts.primary_key.is_empty());
    Ok(facts)
}

/// Build one batch of `schema`; `column` answers the columns it knows and
/// every other column takes the catalog default.
fn rows<T>(
    schema: &SchemaRef,
    items: &[T],
    column: fn(&str, &[T]) -> DFResult<Option<ArrayRef>>,
) -> DFResult<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| match column(field.name(), items)? {
            Some(array) => Ok(cast(&array, field.data_type())?),
            None => default_array(field, items.len()),
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

fn strings<T>(items: &[T], value: impl Fn(&T) -> String) -> Option<ArrayRef> {
    Some(Arc::new(StringArray::from_iter_values(
        items.iter().map(value),
    )))
}

fn booleans<T>(items: &[T], value: bool) -> Option<ArrayRef> {
    Some(Arc::new(BooleanArray::from(vec![value; items.len()])))
}

fn integers<T>(
    items: &[T],
    value: impl Fn(&T) -> DFResult<i32>,
) -> DFResult<Option<ArrayRef>> {
    let values = items.iter().map(value).collect::<DFResult<Vec<_>>>()?;
    Ok(Some(Arc::new(Int32Array::from(values))))
}

fn joined(values: impl IntoIterator<Item = i16>, separator: &str) -> String {
    values
        .into_iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(separator)
}

fn constraint_column(name: &str, keys: &[TableFacts]) -> DFResult<Option<ArrayRef>> {
    Ok(match name {
        "oid" => integers(keys, |key| key.key_oid(PRIMARY_KEY_CONSTRAINT_OID_BASE))?,
        "conname" => strings(keys, |key| format!("{}_pkey", key.table)),
        "connamespace" => integers(keys, |key| Ok(key.namespace_oid))?,
        "contype" => strings(keys, |_| "p".to_string()),
        "convalidated" | "conislocal" | "connoinherit" => booleans(keys, true),
        "conrelid" => integers(keys, |key| Ok(key.oid))?,
        "conindid" => integers(keys, |key| key.key_oid(PRIMARY_KEY_INDEX_OID_BASE))?,
        "confupdtype" | "confdeltype" | "confmatchtype" => {
            strings(keys, |_| " ".to_string())
        }
        "conkey" => strings(keys, |key| {
            format!("{{{}}}", joined(key.primary_key.iter().copied(), ","))
        }),
        _ => None,
    })
}

fn key_index_column(name: &str, keys: &[TableFacts]) -> DFResult<Option<ArrayRef>> {
    let zeros = |key: &TableFacts| joined(key.primary_key.iter().map(|_| 0), " ");
    Ok(match name {
        "indexrelid" => integers(keys, |key| key.key_oid(PRIMARY_KEY_INDEX_OID_BASE))?,
        "indrelid" => integers(keys, |key| Ok(key.oid))?,
        "indnatts" | "indnkeyatts" => {
            integers(keys, |key| Ok(key.primary_key.len() as i32))?
        }
        "indisunique" | "indisprimary" | "indimmediate" | "indisvalid" | "indisready"
        | "indislive" => booleans(keys, true),
        "indkey" => strings(keys, |key| joined(key.primary_key.iter().copied(), " ")),
        "indcollation" | "indclass" | "indoption" => strings(keys, zeros),
        _ => None,
    })
}

fn declare_not_null(
    batch: &RecordBatch,
    declared: &HashMap<i32, HashSet<String>>,
) -> DFResult<RecordBatch> {
    let schema = batch.schema();
    let relations = batch
        .column(schema.index_of("attrelid")?)
        .as_primitive::<Int32Type>();
    let names = batch.column(schema.index_of("attname")?).as_string::<i32>();
    let position = schema.index_of("attnotnull")?;
    let stock = batch.column(position).as_boolean();
    let not_null: BooleanArray = (0..batch.num_rows())
        .map(|row| {
            Some(
                stock.value(row)
                    || declared
                        .get(&relations.value(row))
                        .is_some_and(|columns| columns.contains(names.value(row))),
            )
        })
        .collect();
    let mut columns = batch.columns().to_vec();
    columns[position] = Arc::new(not_null);
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// `pg_am.oid` of the built-in GIN method in the stock catalog.
const GIN_ACCESS_METHOD: i32 = 2742;
/// The OIDs below are in the range PostgreSQL never assigns in a release.
const HNSW_ACCESS_METHOD: i32 = 8000;

fn access_method_column(name: &str, methods: &[i32]) -> DFResult<Option<ArrayRef>> {
    Ok(match name {
        "oid" => integers(methods, |oid| Ok(*oid))?,
        "amname" => strings(methods, |_| "hnsw".to_string()),
        "amhandler" => strings(methods, |_| "hnswhandler".to_string()),
        "amtype" => strings(methods, |_| "i".to_string()),
        _ => None,
    })
}

/// The operator class of a LakeSoul index, as `CREATE INDEX` names it.
///
/// `CREATE INDEX` uses `vector_l2_ops` for a vector column and the text
/// analyzer for a text column when no class is written, so those two are the
/// defaults of their access method here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexOperatorClass {
    VectorL2,
    VectorIp,
    Text,
}

impl IndexOperatorClass {
    const ALL: [Self; 3] = [Self::VectorL2, Self::VectorIp, Self::Text];

    /// The class of a vector index metric, if `CREATE INDEX` has one.
    pub(crate) fn of_metric(metric: &str) -> Option<Self> {
        match metric.to_ascii_uppercase().as_str() {
            "L2" => Some(Self::VectorL2),
            "IP" => Some(Self::VectorIp),
            _ => None,
        }
    }

    pub(crate) fn oid(self) -> i32 {
        match self {
            Self::VectorL2 => 8001,
            Self::VectorIp => 8002,
            Self::Text => 8003,
        }
    }

    pub(crate) fn access_method(self) -> i32 {
        match self {
            Self::VectorL2 | Self::VectorIp => HNSW_ACCESS_METHOD,
            Self::Text => GIN_ACCESS_METHOD,
        }
    }

    pub(crate) fn is_default(self) -> bool {
        matches!(self, Self::VectorL2 | Self::Text)
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::VectorL2 => "vector_l2_ops",
            Self::VectorIp => "vector_ip_ops",
            Self::Text => "text_ops",
        }
    }

    fn input_type(self) -> i32 {
        use datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_TYPE_OID;
        use datafusion_postgres::pgwire::api::Type;

        match self {
            Self::VectorL2 | Self::VectorIp => PG_VECTOR_TYPE_OID as i32,
            Self::Text => Type::TEXT.oid() as i32,
        }
    }
}

fn operator_class_column(
    name: &str,
    classes: &[IndexOperatorClass],
) -> DFResult<Option<ArrayRef>> {
    Ok(match name {
        "oid" => integers(classes, |class| Ok(class.oid()))?,
        "opcmethod" => integers(classes, |class| Ok(class.access_method()))?,
        "opcname" => strings(classes, |class| class.name().to_string()),
        // `pg_catalog` and the bootstrap superuser, like the stock rows.
        "opcnamespace" => integers(classes, |_| Ok(11))?,
        "opcowner" => integers(classes, |_| Ok(10))?,
        "opcintype" => integers(classes, |class| Ok(class.input_type()))?,
        "opcdefault" => Some(Arc::new(BooleanArray::from_iter(
            classes.iter().map(|class| Some(class.is_default())),
        ))),
        _ => None,
    })
}

/// `pg_table_is_visible(oid)`: whether the bare name finds this relation.
///
/// Relation OIDs are local to a connection, so one a client holds came from an
/// earlier `pg_class` scan, which recorded its name. Other OIDs name no
/// relation and yield NULL, as in PostgreSQL.
#[derive(Debug)]
pub(super) struct PgTableIsVisible {
    search_path: SearchPathHandle,
    indexes: Arc<PgIndexCatalog>,
}

impl PgTableIsVisible {
    pub(super) fn new(
        search_path: SearchPathHandle,
        indexes: Arc<PgIndexCatalog>,
    ) -> Self {
        Self {
            search_path,
            indexes,
        }
    }
}

/// The first schema of the search path that holds a relation called `name`.
/// Tables, views and indexes share one namespace, so each shadows the others.
fn first_schema_with(resolver: &SearchPathResolver, name: &str) -> Option<String> {
    // The table lookup covers `pg_temp` but no indexes; the index lookup stops
    // at the first index or table but skips `pg_temp`.
    let table = resolver.resolve_relation(name);
    let index_or_table = match resolver.resolve_index(name) {
        IndexLookup::Index { schema, .. } | IndexLookup::Relation { schema } => {
            Some(schema)
        }
        IndexLookup::Missing => None,
    };
    resolver.all_schemas().into_iter().find(|schema| {
        table.as_ref() == Some(schema) || index_or_table.as_ref() == Some(schema)
    })
}

impl PartialEq for PgTableIsVisible {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.indexes, &other.indexes)
    }
}

impl Eq for PgTableIsVisible {}

impl std::hash::Hash for PgTableIsVisible {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.indexes).hash(state);
    }
}

impl ScalarUDFImpl for PgTableIsVisible {
    fn name(&self) -> &str {
        "pg_table_is_visible"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| {
                // An integer literal is planned as `bigint`.
                Signature::uniform(
                    1,
                    vec![DataType::Int32, DataType::Int64],
                    Volatility::Stable,
                )
            });
        &SIGNATURE
    }

    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let oids = args.args[0].clone().into_array(args.number_rows)?;
        // A value outside the range of this catalog's OIDs names no relation;
        // the cast makes it NULL.
        let oids = cast(&oids, &DataType::Int32)?;
        let oids = oids.as_primitive::<Int32Type>();
        let resolver = self.search_path.resolver();
        let mut visible = BooleanBuilder::with_capacity(oids.len());
        for oid in oids {
            visible.append_option(
                oid.and_then(|oid| self.indexes.relation_name(oid)).map(
                    |(schema, name)| first_schema_with(&resolver, &name) == Some(schema),
                ),
            );
        }
        Ok(ColumnarValue::Array(Arc::new(visible.finish())))
    }
}

/// Splits a catalog vector column into its elements, or into their subscripts.
///
/// `int2vector`/`oidvector` print as `1 2` and count from 0; `int2[]` prints as
/// `{1,2}` and counts from 1. A real array passes through unchanged.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) enum VectorFunction {
    Elements,
    Subscripts,
}

impl ScalarUDFImpl for VectorFunction {
    fn name(&self) -> &str {
        match self {
            Self::Elements => VECTOR_ELEMENTS,
            Self::Subscripts => VECTOR_SUBSCRIPTS,
        }
    }

    fn signature(&self) -> &Signature {
        static ELEMENTS: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(1, Volatility::Immutable));
        static SUBSCRIPTS: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        match self {
            Self::Elements => &ELEMENTS,
            Self::Subscripts => &SUBSCRIPTS,
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(match (self, &arg_types[0]) {
            (Self::Elements, list @ DataType::List(_)) => list.clone(),
            _ => DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let values = args.args[0].clone().into_array(args.number_rows)?;
        let is_list = matches!(values.data_type(), DataType::List(_));
        if is_list && *self == Self::Elements {
            return Ok(ColumnarValue::Array(values));
        }
        let dimensions = match args.args.get(1) {
            Some(dimension) => Some(cast(
                &dimension.clone().into_array(args.number_rows)?,
                &DataType::Int32,
            )?),
            None => None,
        };
        let texts = if is_list {
            None
        } else {
            Some(cast(&values, &DataType::Utf8)?)
        };
        let mut lists = ListBuilder::new(Int32Builder::new());
        for row in 0..args.number_rows {
            // A set-returning function yields no rows for NULL, which is an
            // empty list here: `unnest` would keep a NULL one as a row.
            let known = values.is_valid(row)
                && dimensions.as_ref().is_none_or(|dimensions| {
                    let dimensions = dimensions.as_primitive::<Int32Type>();
                    dimensions.is_valid(row) && dimensions.value(row) == 1
                });
            if known {
                match &texts {
                    Some(texts) => {
                        let text = texts.as_string::<i32>().value(row);
                        let elements = vector_elements(text)?;
                        match self {
                            Self::Elements => lists.values().append_slice(&elements),
                            Self::Subscripts => {
                                let first = i32::from(text.starts_with(['{', '[']));
                                let end = first + elements.len() as i32;
                                (first..end)
                                    .for_each(|index| lists.values().append_value(index));
                            }
                        }
                    }
                    None => {
                        let length = values.as_list::<i32>().value_length(row);
                        (1..=length).for_each(|index| lists.values().append_value(index));
                    }
                }
            }
            lists.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(lists.finish())))
    }
}

fn vector_elements(text: &str) -> DFResult<Vec<i32>> {
    text.split(|ch: char| ch.is_whitespace() || matches!(ch, ',' | '{' | '}' | '[' | ']'))
        .filter(|element| !element.is_empty())
        .map(|element| {
            element.parse().map_err(|_| {
                DataFusionError::Execution(format!(
                    "\"{text}\" is not a catalog vector of integers"
                ))
            })
        })
        .collect()
}

/// Catalog columns PostgreSQL types as a vector or array of integers and this
/// catalog stores as text.
const VECTOR_COLUMNS: [&str; 6] = [
    "indkey",
    "indclass",
    "indoption",
    "indcollation",
    "conkey",
    "confkey",
];

/// Expand the reflection syntax DataFusion lacks in a query that reads
/// `pg_catalog`, or return `None` when the query uses none of it.
///
/// * `unnest(<vector column>)` and `generate_subscripts(array, dim)` become an
///   `unnest` over a list function, so they keep advancing in lockstep within
///   one SELECT, as in PostgreSQL;
/// * `LIKE pattern ESCAPE '/'`, which SQLAlchemy uses to list schemas, becomes
///   the equivalent pattern with the default backslash escape.
pub(crate) fn expand_catalog_syntax(statement: &Statement) -> Option<Statement> {
    if !matches!(statement, Statement::Query(_)) || !reads_pg_catalog(statement) {
        return None;
    }
    let mut statement = statement.clone();
    let mut visitor = CatalogSyntaxVisitor { changed: false };
    let _ = VisitMut::visit(&mut statement, &mut visitor);
    visitor.changed.then_some(statement)
}

fn reads_pg_catalog(statement: &Statement) -> bool {
    visit_relations(statement, |relation| {
        let schema = relation.0.first().and_then(|part| part.as_ident());
        if relation.0.len() == 2
            && schema.is_some_and(|schema| schema.value.eq_ignore_ascii_case(PG_CATALOG))
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

struct CatalogSyntaxVisitor {
    changed: bool,
}

impl VisitorMut for CatalogSyntaxVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Like {
            pattern,
            escape_char,
            ..
        }
        | Expr::ILike {
            pattern,
            escape_char,
            ..
        } = expr
        {
            if let Some(escape) = custom_escape(escape_char.as_deref()) {
                **pattern = backslash_pattern(pattern, escape);
                *escape_char = None;
                self.changed = true;
            }
            return ControlFlow::Continue(());
        }
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let list_function = match function_name(function).as_deref() {
            Some("unnest") if vector_column_argument(function) => VECTOR_ELEMENTS,
            Some("generate_subscripts") if argument_count(function) == 2 => {
                VECTOR_SUBSCRIPTS
            }
            _ => return ControlFlow::Continue(()),
        };
        function.name = ObjectName::from(vec![Ident::new(list_function)]);
        *expr = function_call("unnest", vec![expr.clone()]);
        self.changed = true;
        ControlFlow::Continue(())
    }
}

/// The escape character of a LIKE, when it is not the default backslash.
fn custom_escape(escape: Option<&Expr>) -> Option<char> {
    let Some(Expr::Value(value)) = escape else {
        return None;
    };
    let Value::SingleQuotedString(text) = &value.value else {
        return None;
    };
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (Some(escape), None) if escape != '\\' => Some(escape),
        _ => None,
    }
}

/// `pattern` with `escape` replaced by a backslash. An escaped character keeps
/// its escape, and a backslash, ordinary under another escape, gains one.
///
/// The pattern can hold a parameter, so this is an expression over it rather
/// than a rewritten literal.
fn backslash_pattern(pattern: &Expr, escape: char) -> Expr {
    let text = |value: String| Expr::Value(Value::SingleQuotedString(value).into());
    let escaped = format!(r"(?s)\x{{{:x}}}(.)|(\\)", u32::from(escape));
    function_call(
        "regexp_replace",
        vec![
            pattern.clone(),
            text(escaped),
            text(r"\${1}${2}".to_string()),
            text("g".to_string()),
        ],
    )
}

fn function_call(name: &str, arguments: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: arguments
                .into_iter()
                .map(|argument| FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The unqualified name of a function called bare or through `pg_catalog`.
fn function_name(function: &Function) -> Option<String> {
    let parts = function
        .name
        .0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.to_ascii_lowercase())
        })
        .collect::<Option<Vec<_>>>()?;
    match parts.as_slice() {
        [name] => Some(name.clone()),
        [schema, name] if schema == PG_CATALOG => Some(name.clone()),
        _ => None,
    }
}

fn arguments(function: &Function) -> &[FunctionArg] {
    match &function.args {
        FunctionArguments::List(list) => &list.args,
        _ => &[],
    }
}

fn argument_count(function: &Function) -> usize {
    arguments(function).len()
}

fn vector_column_argument(function: &Function) -> bool {
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = arguments(function)
    else {
        return false;
    };
    let column = match argument {
        Expr::Identifier(ident) => Some(ident),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    };
    column.is_some_and(|column| {
        VECTOR_COLUMNS.contains(&column.value.to_ascii_lowercase().as_str())
    })
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn expand(sql: &str) -> Option<String> {
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .expect("parse")
            .remove(0);
        expand_catalog_syntax(&statement).map(|statement| statement.to_string())
    }

    #[test]
    fn expands_vector_functions_in_catalog_queries_only() {
        let expanded = expand(
            "SELECT unnest(i.indkey), pg_catalog.generate_subscripts(i.indkey, 1), \
                    'unnest(i.indkey)' FROM pg_catalog.pg_index i",
        );
        assert_eq!(
            expanded.as_deref(),
            Some(
                "SELECT unnest(lakesoul_vector_elements(i.indkey)), \
                 unnest(lakesoul_vector_subscripts(i.indkey, 1)), \
                 'unnest(i.indkey)' FROM pg_catalog.pg_index i"
            )
        );
        for sql in [
            "SELECT unnest(t.indkey) FROM public.t",
            "SELECT unnest(x.tags) FROM pg_catalog.pg_class x",
            "SELECT relname FROM pg_catalog.pg_class WHERE relname LIKE 'pg%'",
            r"SELECT 1 FROM pg_catalog.pg_class WHERE relname LIKE 'a\_' ESCAPE '\'",
            "SELECT 1 FROM public.t WHERE v LIKE 'a/_' ESCAPE '/'",
        ] {
            assert_eq!(expand(sql), None, "{sql}");
        }
    }

    #[tokio::test]
    async fn a_custom_escape_keeps_its_meaning() {
        let context = SessionContext::new();
        for (value, pattern, matches) in [
            ("pg_x", "'pg/_' || '%'", true),
            ("pgax", "'pg/_' || '%'", false),
            ("a/b", "'a//b'", true),
            (r"a\b", r"'a\b'", true),
            (r"a\b", r"'a/\b'", true),
            ("a%b", "'a/%b'", true),
            ("axb", "'a/%b'", false),
        ] {
            let sql = format!(
                "SELECT '{value}' LIKE {pattern} ESCAPE '/' \
                 FROM pg_catalog.pg_namespace"
            );
            let expanded = expand(&sql).expect("expanded");
            let expression = expanded
                .trim_start_matches("SELECT ")
                .split(" FROM ")
                .next()
                .expect("projection");
            let batches = context
                .sql(&format!("SELECT {expression}"))
                .await
                .expect("plan")
                .collect()
                .await
                .expect("execute");
            assert_eq!(
                batches[0].column(0).as_boolean().value(0),
                matches,
                "{value} LIKE {pattern}"
            );
        }
    }

    #[test]
    fn catalog_vectors_parse_in_every_stored_form() {
        for text in ["1 20 3", "{1,20,3}", "[1, 20, 3]"] {
            assert_eq!(vector_elements(text).expect("vector"), [1, 20, 3]);
        }
        assert!(vector_elements("").expect("empty").is_empty());
        assert!(vector_elements("a b").is_err());
    }

    #[test]
    fn a_key_with_a_hidden_column_is_not_reported() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let columns = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(attnums(&schema, &columns(&["b", "a"])), [2, 1]);
        assert!(attnums(&schema, &columns(&["a", "hidden"])).is_empty());
    }
}
