// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Table and column comments for the PostgreSQL front end.
//!
//! Column comments are not a separate catalog table: Spark and Flink store
//! them in the Arrow field metadata under `spark_comment`, and LakeSoul's
//! Arrow-Java schema keeps that metadata through `table_info.table_schema` and
//! `table_schema_arrow_ipc`. Table comments are the `comment` entry of
//! `table_info.properties`. This module keeps a session-local view of both so
//! the catalog can answer `col_description`/`obj_description` (and psql's
//! catalog queries) without a metadata round trip per row.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use datafusion::arrow::datatypes::Schema;
use datafusion::prelude::SessionContext;
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_metadata::TableDefinitionUpdate;
use lakesoul_metadata::{MetaDataClientRef, PgViewInfo, pg_schema_of};
use lakesoul_metadata_proto::entity::TableInfo;
use parking_lot::RwLock;

/// Arrow field metadata key used by Spark, Flink and Presto for a column
/// comment. Keep the exact spelling: it is part of the cross-engine format.
pub(crate) const SPARK_COMMENT_KEY: &str = "spark_comment";

/// Table property holding a table comment in Spark/Flink-created tables.
pub(crate) const TABLE_COMMENT_KEY: &str = "comment";

#[derive(Debug, Clone, Default)]
struct RelationComments {
    /// The table/view comment. `None` means no comment; `Some("")` is an
    /// explicitly empty comment.
    table: Option<String>,
    /// Column name -> `spark_comment` value.
    columns: BTreeMap<String, String>,
}

impl RelationComments {
    fn from_schema(schema: Option<&Schema>, table: Option<String>) -> Self {
        let columns = schema
            .map(|schema| {
                schema
                    .fields()
                    .iter()
                    .filter_map(|field| {
                        field
                            .metadata()
                            .get(SPARK_COMMENT_KEY)
                            .map(|comment| (field.name().clone(), comment.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        Self { table, columns }
    }
}

/// Session-local lookup of table and column comments.
///
/// The catalog is refreshed when a connection starts, after a transaction
/// commits, and after a local `COMMENT ON`/table DDL. A peer's comment becomes
/// visible through `refresh`; ordinary catalog queries never hit metadata.
pub(crate) struct CommentCatalog {
    client: MetaDataClientRef,
    database: String,
    context: RwLock<Weak<SessionContext>>,
    relations: RwLock<BTreeMap<(String, String), RelationComments>>,
}

impl std::fmt::Debug for CommentCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CommentCatalog")
            .field("database", &self.database)
            .field("relations", &self.relations.read().keys())
            .finish_non_exhaustive()
    }
}

impl CommentCatalog {
    pub(crate) fn new(client: MetaDataClientRef, database: impl Into<String>) -> Self {
        Self {
            client,
            database: database.into(),
            context: RwLock::new(Weak::new()),
            relations: RwLock::new(BTreeMap::new()),
        }
    }

    pub(crate) fn attach_context(&self, context: &Arc<SessionContext>) {
        *self.context.write() = Arc::downgrade(context);
    }

    pub(crate) fn session_context(&self) -> Option<Arc<SessionContext>> {
        self.context.read().upgrade()
    }

    /// Reload every table and view comment in this namespace.
    pub(crate) async fn refresh(&self) -> lakesoul_metadata::Result<()> {
        let tables = self
            .client
            .list_table_infos_by_namespace(&self.database)
            .await?;
        let views = self.client.list_pg_views(&self.database).await?;
        self.replace_all(&tables, &views);
        Ok(())
    }

    fn replace_all(&self, tables: &[TableInfo], views: &[PgViewInfo]) {
        let mut relations = BTreeMap::new();
        for table in tables {
            let key = relation_key(pg_schema_of(table), &table.table_name);
            relations.insert(key, comments_for_table(table));
        }
        for view in views {
            let key = relation_key(&view.view_schema, &view.view_name);
            relations.insert(key, comments_for_view(view));
        }
        *self.relations.write() = relations;
    }

    /// Seed the catalog from the table infos a session already loads at
    /// start-up.
    pub(crate) fn replace_tables(&self, tables: &[TableInfo]) {
        let mut relations = self.relations.write();
        relations.clear();
        for table in tables {
            let key = relation_key(pg_schema_of(table), &table.table_name);
            relations.insert(key, comments_for_table(table));
        }
    }

    /// Add the view comments after the view catalog has loaded.
    pub(crate) fn replace_views(&self, views: &[PgViewInfo]) {
        let mut relations = self.relations.write();
        for view in views {
            let key = relation_key(&view.view_schema, &view.view_name);
            relations.insert(key, comments_for_view(view));
        }
    }

    pub(crate) fn upsert_table(&self, table: &TableInfo) {
        let key = relation_key(pg_schema_of(table), &table.table_name);
        self.relations
            .write()
            .insert(key, comments_for_table(table));
    }

    pub(crate) fn remove_relation(&self, schema: &str, table: &str) {
        self.relations.write().remove(&relation_key(schema, table));
    }

    pub(crate) fn table_comment(&self, schema: &str, table: &str) -> Option<String> {
        self.relations
            .read()
            .get(&relation_key(schema, table))
            .and_then(|comments| comments.table.clone())
    }

    pub(crate) fn column_comment(
        &self,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Option<String> {
        self.relations
            .read()
            .get(&relation_key(schema, table))
            .and_then(|comments| comments.columns.get(column).cloned())
    }
}

/// Whether a table definition carries any table or column comment.
pub(crate) fn table_has_comments(table: &TableInfo) -> bool {
    table.table_schema.contains(SPARK_COMMENT_KEY)
        || table_properties_comment(&table.properties).is_some()
}

/// Whether a pending definition update changes a comment.
pub(crate) fn update_has_comments(update: &TableDefinitionUpdate) -> bool {
    update
        .schema
        .as_ref()
        .is_some_and(|(schema, _, _)| schema.contains(SPARK_COMMENT_KEY))
        || update
            .properties
            .as_ref()
            .is_some_and(|properties| properties.get(TABLE_COMMENT_KEY).is_some())
}

fn table_properties_comment(properties: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(properties)
        .ok()
        .and_then(|properties| {
            properties
                .get(TABLE_COMMENT_KEY)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
}

fn relation_key(schema: &str, table: &str) -> (String, String) {
    (schema.to_ascii_lowercase(), table.to_ascii_lowercase())
}

fn comments_for_table(table: &TableInfo) -> RelationComments {
    let schema = schema_from_table_info_metadata(
        &table.table_schema,
        &table.table_schema_arrow_ipc,
        &table.table_schema_arrow_ipc_json_hash,
    )
    .ok();
    let table_comment = table_properties_comment(&table.properties);
    RelationComments::from_schema(schema.as_ref(), table_comment)
}

fn comments_for_view(view: &PgViewInfo) -> RelationComments {
    let schema = schema_from_table_info_metadata(
        &view.table_schema,
        &view.table_schema_arrow_ipc,
        &view.table_schema_arrow_ipc_json_hash,
    )
    .ok();
    // View-level comments have no metadata column yet; the view's output
    // columns can still carry `spark_comment`.
    RelationComments::from_schema(schema.as_ref(), None)
}

/// Session-config extension carrying the connection's comment catalog.
#[derive(Debug, Clone)]
pub struct PgCommentCatalog(pub Arc<CommentCatalog>);

/// The connection's comment catalog, when one is installed.
pub(crate) fn comment_catalog(context: &SessionContext) -> Option<Arc<CommentCatalog>> {
    context
        .state()
        .config()
        .get_extension::<PgCommentCatalog>()
        .map(|catalog| Arc::clone(&catalog.0))
}

/// Serialize a table comment into `table_info.properties`, preserving every
/// other property value.
pub(crate) fn with_table_comment(
    properties: &str,
    comment: Option<&str>,
) -> serde_json::Result<serde_json::Value> {
    let mut properties = match serde_json::from_str::<serde_json::Value>(properties)? {
        serde_json::Value::Object(properties) => properties,
        serde_json::Value::Null => serde_json::Map::new(),
        other => {
            return Err(serde_json::Error::io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("table properties are not a JSON object: {other}"),
            )));
        }
    };
    match comment {
        Some(comment) => {
            properties.insert(
                TABLE_COMMENT_KEY.to_string(),
                serde_json::Value::String(comment.to_string()),
            );
        }
        None => {
            properties.remove(TABLE_COMMENT_KEY);
        }
    }
    Ok(serde_json::Value::Object(properties))
}

/// Apply a column comment to a table schema. Only the field's
/// `spark_comment` metadata changes; type metadata and nullability stay
/// untouched.
pub(crate) fn with_column_comment(
    schema: &Schema,
    column: &str,
    comment: Option<&str>,
) -> Option<Schema> {
    let mut fields = schema.fields().to_vec();
    let field = fields
        .iter_mut()
        .find(|field| field.name().eq_ignore_ascii_case(column))?
        .as_ref()
        .clone();
    let mut metadata = field.metadata().clone();
    match comment {
        Some(comment) => {
            metadata.insert(SPARK_COMMENT_KEY.to_string(), comment.to_string());
        }
        None => {
            metadata.remove(SPARK_COMMENT_KEY);
        }
    }
    let field = field.with_metadata(metadata);
    let index = fields
        .iter()
        .position(|candidate| candidate.name().eq_ignore_ascii_case(column))?;
    fields[index] = Arc::new(field);
    Some(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use std::collections::HashMap;

    #[test]
    fn table_comment_preserves_other_properties() {
        let value = with_table_comment(
            r#"{"file_format":"vortex","comment":"old"}"#,
            Some("new"),
        )
        .unwrap();
        assert_eq!(value["file_format"], "vortex");
        assert_eq!(value["comment"], "new");

        let value = with_table_comment(r#"{"comment":"old"}"#, None).unwrap();
        assert!(value.get("comment").is_none());
    }

    #[test]
    fn column_comment_only_changes_spark_comment() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                "pg.type".to_string(),
                "int8".to_string(),
            )])),
        ]);
        let changed = with_column_comment(&schema, "id", Some("primary key")).unwrap();
        assert_eq!(changed.field(0).metadata()["spark_comment"], "primary key");
        assert_eq!(changed.field(0).metadata()["pg.type"], "int8");
        assert_eq!(changed.field(0).data_type(), &DataType::Int64);
        assert!(!changed.field(0).is_nullable());

        let removed = with_column_comment(&changed, "id", None).unwrap();
        assert!(!removed.field(0).metadata().contains_key(SPARK_COMMENT_KEY));
        assert_eq!(removed.field(0).metadata()["pg.type"], "int8");
    }
}
