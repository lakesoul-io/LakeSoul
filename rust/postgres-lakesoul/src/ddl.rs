// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Database and table DDL for the PostgreSQL front end.
//! `ALTER TABLE`'s evolution policy lives in [`crate::alter`].
//!
//! The statements are answered here rather than by DataFusion's own DDL
//! machinery: a PostgreSQL `CREATE TABLE` has no `STORED AS`/`LOCATION`
//! clause, so the table is built through the same
//! [`LakeSoulTableProvider`] constructor the LakeSoul management SQL uses
//! (`CREATE EXTERNAL TABLE ... STORED AS LAKESOUL`), and its metadata is
//! published by the schema provider's `register_table`.
//!
//! Everything the LakeSoul table model does not support is refused with
//! `0A000` instead of being silently dropped: `CREATE TABLE AS`,
//! `TEMPORARY`/`EXTERNAL`/`OR REPLACE` tables, `LIKE`/`CLONE`,
//! `STORED AS`/`LOCATION`, `UNIQUE`/`CHECK`/`FOREIGN KEY` constraints, column
//! defaults, and column types outside the mapping below.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::{Constraints, TableReference, ToDFSchema};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::ViewTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    AlterSchema, AlterSchemaOperation, AlterTable, AlterTableOperation, ColumnDef,
    ColumnOption, CommentDef, CommentObject, ConstraintCharacteristics, CreateTable,
    CreateTableOptions, CreateView, DataType as SqlDataType, ExactNumberInfo, Expr,
    HiveDistributionStyle, Ident, IndexColumn, IndexOption, IndexType, ObjectName,
    ObjectType, Owner, Query, RenameTableNameKind, SchemaName, SqlOption, Statement,
    TableConstraint, TimezoneInfo, UnaryOperator, Value, ViewColumnDef,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datafusion_postgres::QueryHook;
use datafusion_postgres::arrow_pg::datatypes::PG_VECTOR_KEY;
use datafusion_postgres::datafusion_pg_catalog::sql::{
    PostgresCompatibilityParser, is_vector_type,
};
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use datafusion_postgres::pgwire::api::portal::Format;
use lakesoul_common::schema_evolution::column_names_collide;
use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;
use lakesoul_datafusion::catalog::{CatalogSnapshot, LakeSoulProviderOptions};
use lakesoul_datafusion::datasource::table_provider::{
    CREATOR_OPTION, DOMAIN_OPTION, LakeSoulTableProvider,
};
use lakesoul_metadata::{
    LakeSoulMetaDataError, MetaDataClientRef, MetadataChangeSet, PgSchemaChange,
    PgViewChange, PgViewInfo, TableDefinitionUpdate,
};
use lakesoul_metadata_proto::entity::{Namespace, TableInfo};
use pgwire::api::ClientInfo;
use pgwire::api::results::{Response, Tag};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::response::TransactionStatus;
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::catalog::{PUBLIC_SCHEMA, PgDatabaseCatalogList};
use crate::pg_error::user_error;
use crate::schema_catalog::{SchemaCatalog, SchemaEntry, schema_catalog};
use crate::server::ConnectionSession;
use crate::session_settings::{SessionSettingsHook, settings_generation};
use crate::view_catalog::{ViewCatalog, view_catalog, view_schema};

const FEATURE_NOT_SUPPORTED: &str = "0A000";
const UNDEFINED_TABLE: &str = "42P01";
const UNDEFINED_COLUMN: &str = "42703";
const DUPLICATE_TABLE: &str = "42P07";
const DUPLICATE_SCHEMA: &str = "42P06";
const DUPLICATE_DATABASE: &str = "42P04";
const DUPLICATE_COLUMN: &str = "42701";
const INVALID_TABLE_DEFINITION: &str = "42P16";
const SYNTAX_ERROR: &str = "42601";
const INVALID_SCHEMA_NAME: &str = "3F000";
const INVALID_CATALOG_NAME: &str = "3D000";
const DEPENDENT_OBJECTS: &str = "2BP01";
const INVALID_PARAMETER_VALUE: &str = "22023";
const WRONG_OBJECT_TYPE: &str = "42809";
const INTERNAL_ERROR: &str = "XX000";

/// The hash bucket count every table starts with when `WITH
/// (hash_bucket_num = ...)` is absent; the provider uses the same default for
/// primary-key tables. Bucket counts change the physical layout of every
/// future commit, so the value is validated here rather than defaulted
/// silently.
const DEFAULT_HASH_BUCKET_NUM: u32 = 4;
const MAX_HASH_BUCKET_NUM: u32 = 32768;

/// The Arrow canonical JSON extension name (`arrow.json`).
pub(crate) const ARROW_JSON_EXTENSION_NAME: &str = "arrow.json";
/// Field metadata key distinguishing Postgres `json` from `jsonb`.
pub(crate) const PG_JSON_KEY: &str = "pg.json";

/// The Spark/Flink default change column. The PG front end folds column names
/// to lower case, so a declared `rowKinds` is matched case-insensitively and
/// the property stores the schema's actual (lower-case) name.
const DEFAULT_CDC_CHANGE_COLUMN: &str = "rowKinds";

/// The `public` schema of the connection's database: the only schema DDL can
/// target, matching the catalog layer's one-database/one-namespace view.
pub(crate) fn public_schema_for(
    context: &SessionContext,
    database: &str,
) -> PgWireResult<Arc<dyn SchemaProvider>> {
    schema_for(context, database, PUBLIC_SCHEMA)
}

/// Resolve one PG schema provider of the connection's database.
pub(crate) fn schema_for(
    context: &SessionContext,
    database: &str,
    schema: &str,
) -> PgWireResult<Arc<dyn SchemaProvider>> {
    let catalog = context
        .state()
        .catalog_list()
        .catalog(database)
        .ok_or_else(|| {
            user_error(
                UNDEFINED_TABLE,
                format!("database \"{database}\" does not exist"),
            )
        })?;
    catalog.schema(schema).ok_or_else(|| {
        user_error(
            INVALID_SCHEMA_NAME,
            format!("schema \"{schema}\" does not exist"),
        )
    })
}

/// Whether the connection catalog currently resolves a schema.
fn catalog_schema_exists(context: &SessionContext, database: &str, schema: &str) -> bool {
    context
        .state()
        .catalog_list()
        .catalog(database)
        .and_then(|catalog| catalog.schema(schema))
        .is_some()
}

/// One PostgreSQL relation name: the schema and the table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PgName {
    pub schema: String,
    pub table: String,
}

impl PgName {
    pub(crate) fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
        }
    }

    /// The name a Spark/Flink/metadata lookup uses for a public table. A
    /// custom schema is PG-only and is resolved separately.
    pub(crate) fn bare(&self) -> &str {
        &self.table
    }

    /// Canonical key for the block overlay and DDL change maps.
    pub(crate) fn qualified(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

impl std::fmt::Display for PgName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.schema == PUBLIC_SCHEMA {
            f.write_str(&self.table)
        } else {
            write!(f, "{}.{}", self.schema, self.table)
        }
    }
}

/// Whether an unqualified name is being created or looked up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NameUse {
    /// `CREATE TABLE` / `CREATE VIEW`: PostgreSQL creates in the first existing
    /// schema of the search path (`current_schema()`).
    Create,
    /// Every other DDL: the first relation of that name anywhere in the path.
    Lookup,
}

/// The outcome of [`target_table`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ResolvedName {
    Found(PgName),
    /// A lookup found no relation in the active search path.
    Missing,
}

/// Resolve a PG object name inside the connection's database.
///
/// Explicitly qualified names are used verbatim. An unqualified name follows
/// `search_path`: `Create` selects `current_schema()`, `Lookup` selects the
/// first relation with that name. A lookup that finds nothing is reported as
/// [`ResolvedName::Missing`], except when `public` is in the path: the default
/// schema provider can resolve a relation created by a peer since this
/// connection's catalog snapshot, so it is the final lookup step.
pub(crate) fn target_table(
    context: &SessionContext,
    database: &str,
    name: &ObjectName,
    use_: NameUse,
) -> PgWireResult<ResolvedName> {
    let parts = name_parts(name)?;
    let (schema, table) = match parts.as_slice() {
        [table] => {
            validate_relation_name(table)?;
            let Some(handle) = crate::search_path::handle_from_context(context) else {
                // Sessions built without the PG catalog (unit tests) keep the
                // historical public default.
                return Ok(ResolvedName::Found(PgName::new(
                    PUBLIC_SCHEMA,
                    table.clone(),
                )));
            };
            let resolver = handle.resolver();
            return match use_ {
                NameUse::Create => {
                    let Some(schema) = resolver.current_schema() else {
                        return Err(user_error(
                            INVALID_SCHEMA_NAME,
                            "no schema has been selected to create in".to_string(),
                        ));
                    };
                    if matches!(
                        schema.as_str(),
                        "pg_catalog" | "information_schema" | "pg_temp"
                    ) {
                        return Err(user_error(
                            "42501",
                            format!("permission denied to create in schema \"{schema}\""),
                        ));
                    }
                    validate_schema_name(&schema)?;
                    Ok(ResolvedName::Found(PgName::new(schema, table.clone())))
                }
                NameUse::Lookup => Ok(resolver
                    .resolve_relation(table)
                    .or_else(|| {
                        // `public` is DataFusion's default schema: its provider
                        // resolves a table created by a peer since this
                        // connection's snapshot live. Falling back to it keeps
                        // DDL lookups from needing a refresh first; the
                        // handler still reports a genuinely missing relation.
                        resolver.public_in_path().then(|| PUBLIC_SCHEMA.to_string())
                    })
                    .map(|schema| ResolvedName::Found(PgName::new(schema, table.clone())))
                    .unwrap_or(ResolvedName::Missing)),
            };
        }
        [schema, table] => (schema, table),
        [catalog, schema, table] => {
            if catalog != database {
                return Err(user_error(
                    INVALID_CATALOG_NAME,
                    format!(
                        "cross-database reference \"{catalog}\": this connection \
                         uses database \"{database}\""
                    ),
                ));
            }
            (schema, table)
        }
        _ => {
            return Err(feature_not_supported(
                "cross-database CREATE/DROP/ALTER TABLE is not supported: a \
                 connection addresses exactly one database"
                    .to_string(),
            ));
        }
    };
    validate_schema_name(schema)?;
    validate_relation_name(table)?;
    Ok(ResolvedName::Found(PgName::new(
        schema.clone(),
        table.clone(),
    )))
}

/// Resolve `COMMENT ON COLUMN`'s two- or three-part name.
fn comment_column_target(
    context: &SessionContext,
    database: &str,
    name: &ObjectName,
) -> PgWireResult<(PgName, String)> {
    let parts = name_parts(name)?;
    let (table, column) = match parts.as_slice() {
        [table, column] => {
            let Some(handle) = crate::search_path::handle_from_context(context) else {
                return Ok((PgName::new(PUBLIC_SCHEMA, table.clone()), column.clone()));
            };
            let Some(schema) = handle.resolver().resolve_relation(table) else {
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                ));
            };
            (PgName::new(schema, table.clone()), column.clone())
        }
        [schema, table, column] => {
            validate_schema_name(schema)?;
            (PgName::new(schema.clone(), table.clone()), column.clone())
        }
        _ => {
            return Err(feature_not_supported(
                "COMMENT ON COLUMN expects table.column or schema.table.column"
                    .to_string(),
            ));
        }
    };
    validate_relation_name(&table.table)?;
    validate_name(&column)?;
    let _ = database;
    Ok((table, column))
}

/// The schema name and owner of a `CREATE SCHEMA` statement.
///
/// `CREATE SCHEMA AUTHORIZATION role` names the schema after the role when no
/// explicit name is given, matching PostgreSQL.
fn schema_target(
    name: &SchemaName,
    default_owner: &str,
) -> PgWireResult<(String, String)> {
    let (schema, owner) = match name {
        SchemaName::Simple(name) => {
            let schema = simple_object_name(name, "CREATE SCHEMA")?;
            (schema, default_owner.to_string())
        }
        SchemaName::UnnamedAuthorization(role) => {
            let owner = normalize_ident(role)?;
            (owner.clone(), owner)
        }
        SchemaName::NamedAuthorization(name, role) => {
            let schema = simple_object_name(name, "CREATE SCHEMA")?;
            (schema, normalize_ident(role)?)
        }
    };
    validate_schema_name(&schema)?;
    validate_relation_name(&owner)?;
    Ok((schema, owner))
}

/// One unqualified name from an object name.
fn simple_object_name(name: &ObjectName, verb: &str) -> PgWireResult<String> {
    let parts = name_parts(name)?;
    let [name] = parts.as_slice() else {
        return Err(feature_not_supported(format!(
            "{verb} accepts one schema name"
        )));
    };
    Ok(name.clone())
}

/// Reject names that cannot be a PostgreSQL schema in this front end.
pub(crate) fn validate_schema_name(schema: &str) -> PgWireResult<()> {
    if schema.is_empty()
        || schema == "pg_catalog"
        || schema == "information_schema"
        || schema.starts_with("pg_")
    {
        return Err(user_error(
            INVALID_SCHEMA_NAME,
            format!("schema \"{schema}\" is reserved"),
        ));
    }
    validate_relation_name(schema)
}

/// Rewrite `ALTER TABLE [IF EXISTS] [ONLY] name SET SCHEMA schema`, which
/// sqlparser 0.62 cannot parse, to `... SET (lakesoul_move_to_schema =
/// '<schema>')`. The schema identifier is normalized here (unquoted names fold
/// to lower case) and carried as a string literal; [`move_to_schema_option`]
/// recognizes the option. Anything else is left to the parser.
pub(crate) fn rewrite_move_to_schema(sql: &str) -> Option<String> {
    // Only tokenize a statement that mentions SCHEMA; every statement
    // passes through here.
    if !sql
        .as_bytes()
        .windows(6)
        .any(|window| window.eq_ignore_ascii_case(b"schema"))
    {
        return None;
    }
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()?;
    let tokens: Vec<Token> = tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect();
    let keyword = |token: &Token, expected: Keyword| matches!(token, Token::Word(word) if word.quote_style.is_none() && word.keyword == expected);
    let mut position = 0;
    let mut prefix = String::from("ALTER TABLE ");
    if !keyword(tokens.get(position)?, Keyword::ALTER)
        || !keyword(tokens.get(position + 1)?, Keyword::TABLE)
    {
        return None;
    }
    position += 2;
    if keyword(tokens.get(position)?, Keyword::IF) {
        if !keyword(tokens.get(position + 1)?, Keyword::EXISTS) {
            return None;
        }
        prefix.push_str("IF EXISTS ");
        position += 2;
    }
    if keyword(tokens.get(position)?, Keyword::ONLY) {
        prefix.push_str("ONLY ");
        position += 1;
    }
    // The table name: identifiers separated by periods.
    let mut expect_ident = true;
    while let Some(token) = tokens.get(position) {
        match token {
            Token::Word(word) if expect_ident => {
                if word.quote_style.is_none() && word.keyword == Keyword::SET {
                    break;
                }
                prefix.push_str(&token.to_string());
            }
            Token::Period if !expect_ident => prefix.push('.'),
            _ => break,
        }
        expect_ident = !expect_ident;
        position += 1;
    }
    if expect_ident
        || !keyword(tokens.get(position)?, Keyword::SET)
        || !keyword(tokens.get(position + 1)?, Keyword::SCHEMA)
    {
        return None;
    }
    position += 2;
    let Token::Word(schema) = tokens.get(position)? else {
        return None;
    };
    position += 1;
    if tokens.get(position) == Some(&Token::SemiColon) {
        position += 1;
    }
    if position != tokens.len() {
        return None;
    }
    let schema = if schema.quote_style.is_some() {
        schema.value.clone()
    } else {
        schema.value.to_ascii_lowercase()
    };
    let escaped = schema.replace('\'', "''");
    Some(format!(
        "{prefix} SET (lakesoul_move_to_schema = '{escaped}')"
    ))
}

/// The reserved `ALTER TABLE ... SET (lakesoul_move_to_schema = '<schema>')`
/// option produced by [`rewrite_move_to_schema`].
fn move_to_schema_option(alter: &AlterTable) -> PgWireResult<Option<String>> {
    let [AlterTableOperation::SetOptionsParens { options }] = alter.operations.as_slice()
    else {
        return Ok(None);
    };
    let [SqlOption::KeyValue { key, value }] = options.as_slice() else {
        return Ok(None);
    };
    if !key.value.eq_ignore_ascii_case("lakesoul_move_to_schema") {
        return Ok(None);
    }
    match value {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(schema) => Ok(Some(schema.clone())),
            _ => Err(user_error(
                INVALID_TABLE_DEFINITION,
                "invalid SET SCHEMA target".to_string(),
            )),
        },
        _ => Err(user_error(
            INVALID_TABLE_DEFINITION,
            "invalid SET SCHEMA target".to_string(),
        )),
    }
}

/// Relation names become `schema.table` keys and path segments.
///
/// A dot in either part would make `schema.table` ambiguous for ACL keys,
/// `SHOW TAGS`, index UDF arguments and `lakesoul_*` functions, so it is
/// refused even though PostgreSQL allows a quoted dot.
pub(crate) fn validate_relation_name(name: &str) -> PgWireResult<()> {
    validate_name(name)?;
    if name.contains('.') {
        return Err(feature_not_supported(format!(
            "name \"{name}\" contains '.', which LakeSoul cannot represent in \
             schema-qualified relation names"
        )));
    }
    Ok(())
}

/// A table name resolved for `DROP TABLE`: a session temp table or a
/// persistent `public` table.
enum DropTarget {
    Temp(String),
    Table(PgName),
}

impl DropTarget {
    fn name(&self) -> &str {
        match self {
            Self::Temp(name) | Self::Table(PgName { table: name, .. }) => name,
        }
    }
}

/// The objects a schema still owns, with staged DDL folded in.
struct SchemaObjects {
    tables: Vec<TableInfo>,
    views: Vec<PgViewInfo>,
    created_tables: Vec<String>,
    created_views: Vec<String>,
}

/// Answers database and table DDL through LakeSoul metadata.
pub struct DdlStatementHook {
    client: MetaDataClientRef,
    database: String,
    warehouse: Option<String>,
    /// The domain new namespaces and tables are created in under domain enforcement;
    /// `None` keeps the `public` default.
    domain: Option<String>,
    /// The connecting user, written as the new table's logical owner.
    user: String,
    catalog_snapshot: Arc<CatalogSnapshot>,
}

impl DdlStatementHook {
    pub fn new(
        client: MetaDataClientRef,
        database: String,
        warehouse: Option<String>,
        domain: Option<String>,
        user: String,
        catalog_snapshot: Arc<CatalogSnapshot>,
    ) -> Self {
        Self {
            client,
            database,
            warehouse,
            domain,
            user,
            catalog_snapshot,
        }
    }

    async fn create_database(
        &self,
        statement: &Statement,
        context: &SessionContext,
    ) -> PgWireResult<Response> {
        let (database, if_not_exists) = database_options(statement)?;
        crate::acl::require_create_database(context, self.domain.as_deref())?;
        let namespace = Namespace {
            namespace: database.clone(),
            properties: "{}".to_string(),
            comment: String::new(),
            domain: self.domain.as_deref().unwrap_or("public").to_string(),
            creator: self.user.clone(),
        };
        match self.client.create_namespace(namespace).await {
            Ok(()) => {}
            Err(LakeSoulMetaDataError::PostgresError(error))
                if error.code() == Some(&SqlState::UNIQUE_VIOLATION) =>
            {
                if !if_not_exists {
                    return Err(user_error(
                        DUPLICATE_DATABASE,
                        format!("database \"{database}\" already exists"),
                    ));
                }
                return Ok(Response::Execution(Tag::new("CREATE DATABASE")));
            }
            Err(error) => {
                return Err(user_error(
                    "XX000",
                    format!("creating database \"{database}\": {error}"),
                ));
            }
        }

        if let Some(catalogs) = context
            .state()
            .catalog_list()
            .downcast_ref::<PgDatabaseCatalogList>()
        {
            catalogs.register_database(database);
        }
        if let Err(error) = self.catalog_snapshot.refresh().await {
            tracing::warn!(%error, "catalog refresh after creating a database failed");
        }
        Ok(Response::Execution(Tag::new("CREATE DATABASE")))
    }

    fn schema_provider(
        &self,
        context: &SessionContext,
        schema: &str,
    ) -> PgWireResult<Arc<dyn SchemaProvider>> {
        schema_for(context, &self.database, schema)
    }

    /// The effective user (after `SET ROLE`) and domain a new schema belongs
    /// to.
    ///
    /// Under `--rbac` the token's group is the creator's domain; the server's
    /// write domain is only a fallback for non-RBAC or pre-cluster sessions.
    fn schema_owner(&self, context: &SessionContext) -> (String, String) {
        let state = context.state();
        let identity = state
            .config()
            .options()
            .extensions
            .get::<crate::session::PgIdentityConfig>();
        let creator = self.effective_user(context);
        let domain = identity
            .and_then(|identity| identity.domain.clone())
            .or_else(|| self.domain.clone())
            .unwrap_or_else(|| PUBLIC_SCHEMA.to_string());
        (creator, domain)
    }

    fn effective_user(&self, context: &SessionContext) -> String {
        crate::policy_rules::policy_session(context)
            .map(|policy| policy.current_user())
            .unwrap_or_else(|| self.user.clone())
    }

    /// Require that the current user may act as `owner`.
    ///
    /// PostgreSQL lets a schema be created for, or transferred to, a role the
    /// current user can `SET ROLE` to. Without `--rbac` there is no role
    /// directory, so the name is accepted as before.
    async fn require_assignable_role(
        &self,
        context: &SessionContext,
        owner: &str,
    ) -> PgWireResult<()> {
        let Some(policy) = crate::policy_rules::policy_session(context) else {
            return Ok(());
        };
        policy
            .reload_roles(self.client.as_ref())
            .await
            .map_err(|error| {
                user_error(INTERNAL_ERROR, format!("reading role membership: {error}"))
            })?;
        let roles = policy.roles();
        let current = policy.current_user();
        // JWT-only users need no `pg_roles` row to own objects under their
        // own name; only a different role must exist in the directory.
        if owner == current {
            return Ok(());
        }
        if roles.role_by_name(owner).is_none() {
            return Err(user_error(
                "42704",
                format!("role \"{owner}\" does not exist"),
            ));
        }
        if roles
            .role_by_name(&current)
            .is_some_and(|role| role.superuser)
            || roles
                .effective_role_names(&current)
                .iter()
                .any(|role| role == owner)
        {
            Ok(())
        } else {
            Err(user_error(
                crate::acl::INSUFFICIENT_PRIVILEGE,
                format!("permission denied to set role \"{owner}\""),
            ))
        }
    }

    fn schema_catalog(&self, context: &SessionContext) -> Option<Arc<SchemaCatalog>> {
        schema_catalog(context)
    }

    fn schema_entry(
        &self,
        context: &SessionContext,
        schema: &str,
    ) -> Option<SchemaEntry> {
        self.schema_catalog(context)
            .and_then(|catalog| catalog.entry(schema))
    }

    /// Resolve a schema's owner/comment, falling back to a live registry read
    /// when a peer created it after this connection's last refresh.
    async fn live_schema_entry(
        &self,
        context: &SessionContext,
        schema: &str,
    ) -> PgWireResult<Option<SchemaEntry>> {
        if let Some(catalog) = self.schema_catalog(context)
            && catalog.is_pending(schema)
        {
            return Ok(catalog.entry(schema));
        }
        if let Some(entry) = self.schema_entry(context, schema) {
            return Ok(Some(entry));
        }
        let infos = self
            .client
            .list_pg_schema_infos(&self.database)
            .await
            .map_err(|error| {
                user_error(INTERNAL_ERROR, format!("reading schemas: {error}"))
            })?;
        if let Some(info) = infos.iter().find(|info| info.schema == schema) {
            return Ok(Some(SchemaEntry {
                creator: info.creator.clone(),
                domain: info.domain.clone(),
                comment: info.comment.clone(),
            }));
        }
        if catalog_schema_exists(context, &self.database, schema) {
            return Ok(Some(SchemaEntry::default()));
        }
        Ok(None)
    }

    /// Table name from a PG object name, resolved through `search_path`.
    fn target(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<PgName> {
        match target_table(context, &self.database, name, NameUse::Lookup)? {
            ResolvedName::Found(table) => Ok(table),
            ResolvedName::Missing => Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
            )),
        }
    }

    /// An unqualified `CREATE TABLE`/`CREATE VIEW` target: `current_schema()`.
    fn create_target(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<PgName> {
        match target_table(context, &self.database, name, NameUse::Create)? {
            ResolvedName::Found(table) => Ok(table),
            ResolvedName::Missing => unreachable!("Create never returns Missing"),
        }
    }

    /// A lookup target that may be absent (`DROP ... IF EXISTS`).
    fn lookup_target(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<Option<PgName>> {
        match target_table(context, &self.database, name, NameUse::Lookup)? {
            ResolvedName::Found(table) => Ok(Some(table)),
            ResolvedName::Missing => Ok(None),
        }
    }

    /// Resolve a `DROP TABLE` name. An unqualified name selects a session
    /// temp table before the search path, matching PostgreSQL's shadowing
    /// rule; `pg_temp.name` always selects the temp table and
    /// `public.name` always selects the persistent one.
    fn drop_target(
        &self,
        name: &ObjectName,
        context: &SessionContext,
    ) -> PgWireResult<Option<DropTarget>> {
        let parts = name_parts(name)?;
        let temp = crate::temp_table::temp_catalog(context);
        match parts.as_slice() {
            [table] => {
                if temp.as_ref().is_some_and(|temp| temp.exists(table)) {
                    Ok(Some(DropTarget::Temp(table.clone())))
                } else {
                    validate_relation_name(table)?;
                    Ok(self.lookup_target(name, context)?.map(DropTarget::Table))
                }
            }
            [schema, table] if schema == crate::temp_table::TEMP_SCHEMA => {
                Ok(Some(DropTarget::Temp(table.clone())))
            }
            [schema, table] => {
                validate_schema_name(schema)?;
                validate_relation_name(table)?;
                Ok(Some(DropTarget::Table(PgName::new(
                    schema.clone(),
                    table.clone(),
                ))))
            }
            _ => Err(feature_not_supported(
                "cross-database DROP TABLE is not supported: a connection \
                 addresses exactly one database"
                    .to_string(),
            )),
        }
    }

    fn table_location(
        &self,
        warehouse: &str,
        schema: &str,
        table: &str,
    ) -> PgWireResult<String> {
        // The database, schema and table become path segments; validation
        // keeps them from adding segments of their own. `public` keeps the
        // legacy path so existing tables are not moved.
        validate_name(&self.database)?;
        validate_schema_name(schema)?;
        if schema == PUBLIC_SCHEMA {
            Ok(format!(
                "{}/{}/{}",
                warehouse.trim_end_matches('/'),
                self.database,
                table
            ))
        } else {
            Ok(format!(
                "{}/{}/{}/{}",
                warehouse.trim_end_matches('/'),
                self.database,
                schema,
                table
            ))
        }
    }

    /// Validate and build a new table without publishing it.
    async fn prepare_create(
        &self,
        create: &CreateTable,
        context: &SessionContext,
    ) -> PgWireResult<(PgName, LakeSoulTableProvider)> {
        reject_unsupported_create(create)?;
        crate::acl::require_namespace_write(context, &self.database)?;
        let table = self.create_target(&create.name, context)?;
        crate::acl::require_schema_create(context, &self.database, &table.schema)?;
        self.ensure_no_view(&table, context)?;
        let (schema, primary_key) = build_schema(&create.columns, &create.constraints)?;
        let primary_keys = primary_key_names(&schema, primary_key.as_deref());
        let partition_cols = partition_columns(&create.hive_distribution, &schema)?;
        let mut options = table_options(&create.table_options)?;
        if let Some(comment) = &create.comment {
            options.insert(
                crate::comment::TABLE_COMMENT_KEY.to_string(),
                comment_def_text(comment).to_string(),
            );
        }
        crate::index_ddl::normalize_and_validate_index_options(
            table.bare(),
            &mut options,
            &schema,
            &primary_keys,
        )?;
        check_create_options(table.bare(), &options)?;
        let provider = self
            .prepare_table(
                &table,
                &schema,
                primary_key.as_deref(),
                partition_cols,
                options,
                create.if_not_exists,
                context,
            )
            .await?;
        Ok((table, provider))
    }

    /// Build a table provider from a validated schema. Shared by `CREATE
    /// TABLE` and `CREATE TABLE AS`; `primary_key` is a list of column
    /// indices, if the table declares one.
    #[allow(clippy::too_many_arguments)]
    async fn prepare_table(
        &self,
        table: &PgName,
        schema: &Schema,
        primary_key: Option<&[usize]>,
        partition_cols: Vec<String>,
        mut options: HashMap<String, String>,
        if_not_exists: bool,
        context: &SessionContext,
    ) -> PgWireResult<LakeSoulTableProvider> {
        let warehouse = self.warehouse.as_deref().ok_or_else(|| {
            feature_not_supported(
                "CREATE TABLE needs a configured warehouse: start the server with \
                 --warehouse-prefix so table data has a location"
                    .to_string(),
            )
        })?;
        let primary_keys = primary_key_names(schema, primary_key);
        crate::index_ddl::normalize_and_validate_index_options(
            table.bare(),
            &mut options,
            schema,
            &primary_keys,
        )?;
        check_create_options(table.bare(), &options)?;
        // A declared vector index starts unavailable. The vector maintenance
        // worker defaults to the balanced policy for new declarations.
        if options.contains_key("vector_index_columns") {
            options
                .entry("vector_index_maintenance".to_string())
                .or_insert_with(|| "deferred".to_string());
            options
                .entry("vector_maintenance_mode".to_string())
                .or_insert_with(|| "balanced".to_string());
            options
                .entry("vector_index_available".to_string())
                .or_insert_with(|| "false".to_string());
        }

        let mut location_options = options;
        location_options
            .entry("file_format".to_string())
            .or_insert_with(|| "vortex-compact".to_string());
        location_options
            .entry("hash_bucket_num".to_string())
            .or_insert_with(|| DEFAULT_HASH_BUCKET_NUM.to_string());

        normalize_cdc_options(&mut location_options, schema)?;
        // Set after the user's options were validated, which refuses this key:
        // the domain comes from the connection's token, never from SQL.
        if let Some(domain) = &self.domain {
            location_options.insert(DOMAIN_OPTION.to_string(), domain.clone());
        }
        location_options.insert(CREATOR_OPTION.to_string(), self.user.clone());
        // The provider reads this reserved option into `TableInfo.pg_schema`.
        location_options.insert("pg_schema".to_string(), table.schema.clone());
        location_options.insert("lakesoul_namespace".to_string(), self.database.clone());

        let mut constraints = Constraints::default();
        if let Some(indices) = primary_key {
            constraints.extend(Constraints::new_unverified(vec![
                datafusion::common::Constraint::PrimaryKey(indices.to_vec()),
            ]));
        }
        let command = datafusion::logical_expr::CreateExternalTable {
            schema: Arc::new(
                schema
                    .clone()
                    .to_dfschema()
                    .map_err(|error| PgWireError::ApiError(Box::new(error)))?,
            ),
            // The provider reads the namespace from the schema part of the
            // name; registration below uses the bare table name in `public`.
            name: TableReference::partial(table.schema.clone(), table.table.clone()),
            locations: vec![self.table_location(
                warehouse,
                &table.schema,
                &table.table,
            )?],
            file_type: "LAKESOUL".to_string(),
            table_partition_cols: partition_cols,
            if_not_exists,
            or_replace: false,
            temporary: false,
            definition: None,
            order_exprs: Vec::new(),
            unbounded: false,
            options: location_options,
            constraints,
            column_defaults: HashMap::new(),
        };

        let state = context.state();
        LakeSoulTableProvider::new_from_create_external_table(
            &state,
            Arc::clone(&self.client),
            &command,
        )
        .await
        .map_err(|error| {
            user_error(
                "XX000",
                format!("creating table \"{}\": {error}", table.table),
            )
        })
    }

    /// Plan a CTAS query and return its DataFrame (the rows are written later,
    /// once the target table exists).
    async fn query_dataframe(
        &self,
        create: &CreateTable,
        context: &SessionContext,
    ) -> PgWireResult<DataFrame> {
        let query = create.query.as_ref().ok_or_else(|| {
            user_error(INTERNAL_ERROR, "CTAS without a query".to_string())
        })?;
        let sql = query.to_string();
        let plan = context
            .state()
            .create_logical_plan(&sql)
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
        Ok(DataFrame::new(context.state(), plan))
    }

    /// Normalize the query's output names the way `CREATE TABLE` normalizes
    /// column identifiers. A CTAS column list renames the output columns; the
    /// insert later projects by position, so the query itself does not need
    /// rewriting.
    fn query_schema(
        &self,
        create: &CreateTable,
        schema: &Schema,
    ) -> PgWireResult<Schema> {
        if !create.columns.is_empty() && create.columns.len() != schema.fields().len() {
            return Err(user_error(
                SYNTAX_ERROR,
                format!(
                    "CREATE TABLE AS specifies {} column names but the query \
                     returns {} columns",
                    create.columns.len(),
                    schema.fields().len()
                ),
            ));
        }
        let mut names = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let ident = match create.columns.get(index) {
                Some(column) => &column.name,
                None => &Ident::new(field.name()),
            };
            let name = normalize_column_ident(ident)?;
            if let Some(existing) = names
                .iter()
                .find(|existing: &&String| column_names_collide(existing, &name))
            {
                return Err(user_error(
                    DUPLICATE_COLUMN,
                    format!(
                        "column \"{name}\" collides with column \"{existing}\" in \
                         the query result"
                    ),
                ));
            }
            names.push(name);
        }
        let fields = schema
            .fields()
            .iter()
            .zip(names)
            .map(|(field, name)| {
                // A CTAS target is a stored table, not a query: view types
                // (`Utf8View` and friends) are an execution detail and the
                // LakeSoul writer, including primary-key hashing, expects the
                // normalized Arrow type.
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_name(name)
                        .with_data_type(
                            lakesoul_io::helpers::transform::normalize_data_type_for_java(
                                field.data_type(),
                            ),
                        )
                        .with_metadata(field.metadata().clone()),
                )
            })
            .collect::<Vec<_>>();
        Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    /// Run `INSERT INTO <schema>.<table> <query>` through the ordinary
    /// insert path. The schema is kept: a bare target would re-resolve through
    /// the session's default schema and could write the same-named public
    /// table instead of the CTAS target.
    async fn insert_query(
        &self,
        table: &PgName,
        query: &Query,
        context: &SessionContext,
        status: TransactionStatus,
    ) -> PgWireResult<Response> {
        let target = TableReference::partial(table.schema.clone(), table.table.clone());
        let sql = format!("INSERT INTO {} {query}", target.to_quoted_string());
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql)
            .map_err(|error| user_error(SYNTAX_ERROR, error.to_string()))?;
        let Some(Statement::Insert(insert)) = statements.into_iter().next() else {
            return Err(user_error(
                INTERNAL_ERROR,
                "CTAS insert did not parse as INSERT".to_string(),
            ));
        };
        crate::insert::run(
            &insert,
            context,
            status,
            &self.database,
            &Format::UnifiedText,
        )
        .await
    }

    /// Validate and build a permanent CTAS target without publishing it.
    async fn prepare_create_as(
        &self,
        create: &CreateTable,
        context: &SessionContext,
    ) -> PgWireResult<(PgName, LakeSoulTableProvider, DataFrame)> {
        reject_unsupported_ctas(create)?;
        crate::acl::require_namespace_write(context, &self.database)?;
        let table = self.create_target(&create.name, context)?;
        crate::acl::require_schema_create(context, &self.database, &table.schema)?;
        self.ensure_no_view(&table, context)?;
        if crate::temp_table::temp_catalog(context)
            .is_some_and(|temp| temp.exists(&table.table))
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!(
                    "relation \"{}\" already exists as a temporary table",
                    table.table
                ),
            ));
        }
        let data = self.query_dataframe(create, context).await?;
        let schema = self.query_schema(create, data.schema().as_arrow())?;
        let mut options = table_options(&create.table_options)?;
        if let Some(comment) = &create.comment {
            options.insert(
                crate::comment::TABLE_COMMENT_KEY.to_string(),
                comment_def_text(comment).to_string(),
            );
        }
        let (schema, primary_key) = ctas_primary_key(schema, &mut options)?;
        let provider = self
            .prepare_table(
                &table,
                &schema,
                primary_key.as_deref(),
                Vec::new(),
                options,
                create.if_not_exists,
                context,
            )
            .await?;
        Ok((table, provider, data))
    }

    async fn create_table_as(
        &self,
        create: &CreateTable,
        context: &SessionContext,
        status: TransactionStatus,
    ) -> PgWireResult<Response> {
        let (table, provider, _data) = self.prepare_create_as(create, context).await?;
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let created_info = provider.table_info().as_ref().clone();
        let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(provider);
        let existed = schema_provider
            .register_table(table.bare().to_string(), provider)
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .is_some();
        if existed {
            if create.if_not_exists {
                return Ok(Response::Execution(Tag::new("SELECT")));
            }
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        let query = create.query.as_ref().ok_or_else(|| {
            user_error(INTERNAL_ERROR, "CTAS without a query".to_string())
        })?;
        if let Err(error) = self.insert_query(&table, query, context, status).await {
            // PostgreSQL's CTAS is atomic. Outside a block there is no staged
            // metadata to roll back, so remove the target on a best-effort
            // basis.
            let _ = schema_provider.deregister_table(table.bare());
            self.remove_table_comments(context, &table);
            return Err(error);
        }
        self.upsert_table_comments(context, &created_info);
        Ok(Response::Execution(Tag::new("SELECT")))
    }

    async fn create_table_as_staged(
        &self,
        create: &CreateTable,
        context: &SessionContext,
        transaction: &crate::transaction::SharedTransaction,
        status: TransactionStatus,
    ) -> PgWireResult<Response> {
        let (table, provider, _data) = self.prepare_create_as(create, context).await?;
        let schema_provider = self.schema_provider(context, &table.schema)?;
        if schema_provider.table_exist(table.bare()) {
            if create.if_not_exists {
                return Ok(Response::Execution(Tag::new("SELECT")));
            }
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        if transaction
            .lock()
            .as_ref()
            .is_some_and(|state| state.catalog.view_info(&table.qualified()).is_some())
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        let table_info = provider.table_info().as_ref().clone();
        let pending_provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(provider.mark_pending_definition());
        {
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while CREATE TABLE AS was running"
                        .to_string(),
                ));
            };
            let key = table.qualified();
            if state.ddl.creates.contains_key(&key) || state.catalog.table(&key).is_some()
            {
                if create.if_not_exists {
                    return Ok(Response::Execution(Tag::new("SELECT")));
                }
                return Err(user_error(
                    DUPLICATE_TABLE,
                    format!("relation \"{table}\" already exists"),
                ));
            }
            state.ddl.comments_changed |= crate::comment::table_has_comments(&table_info);
            state.ddl.creates.insert(
                key.clone(),
                crate::ddl_transaction::PendingCreate { table_info },
            );
            state.catalog.register(key.clone(), pending_provider);
            state.pending_acl.created.insert(key);
        }
        let query = create.query.as_ref().ok_or_else(|| {
            user_error(INTERNAL_ERROR, "CTAS without a query".to_string())
        })?;
        self.insert_query(&table, query, context, status).await?;
        Ok(Response::Execution(Tag::new("SELECT")))
    }

    async fn create_temp_table(
        &self,
        create: &CreateTable,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        reject_unsupported_temp_create(create)?;
        let parts = name_parts(&create.name)?;
        let table = match parts.as_slice() {
            [table] => table.clone(),
            [schema, table] if schema == crate::temp_table::TEMP_SCHEMA => table.clone(),
            [schema, _] => {
                return Err(feature_not_supported(format!(
                    "temporary tables live in pg_temp, not schema \"{schema}\""
                )));
            }
            _ => {
                return Err(feature_not_supported(
                    "cross-database temporary tables are not supported".to_string(),
                ));
            }
        };
        let temp = crate::temp_table::temp_catalog(context).ok_or_else(|| {
            user_error(
                INTERNAL_ERROR,
                "the connection has no temporary-table catalog".to_string(),
            )
        })?;
        if temp.exists(&table) {
            if create.if_not_exists {
                return Ok(Response::Execution(Tag::new("CREATE TABLE")));
            }
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        let dir = temp.allocate_dir().map_err(|error| {
            user_error(
                INTERNAL_ERROR,
                format!("creating temporary table directory: {error}"),
            )
        })?;
        let schema = if create.query.is_some() {
            let data = self.query_dataframe(create, context).await?;
            let schema = self.query_schema(create, data.schema().as_arrow())?;
            let original: Vec<String> = data
                .schema()
                .as_arrow()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            let mut data = data;
            for (index, old) in original.iter().enumerate() {
                let new = schema.field(index).name();
                if old != new {
                    data = data
                        .with_column_renamed(old, new)
                        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
                }
            }
            if let Err(error) = crate::temp_table::write_parquet_dir(data, &dir).await {
                let _ = std::fs::remove_dir_all(&dir);
                return Err(PgWireError::ApiError(Box::new(error)));
            }
            Arc::new(schema)
        } else {
            let (schema, _) = build_schema(&create.columns, &create.constraints)?;
            Arc::new(schema)
        };
        let provider = Arc::new(crate::temp_table::TempTableProvider::new(
            table.clone(),
            dir,
            schema,
        ));
        let provider_id = provider.id();
        temp.register(table.clone(), provider);
        if let Some(transaction) = transaction {
            let mut block = transaction.lock();
            if let Some(state) = block.as_mut() {
                state.temp_created.push((table, provider_id));
            }
        }
        Ok(Response::Execution(Tag::new("CREATE TABLE")))
    }

    fn views(&self, context: &SessionContext) -> PgWireResult<Arc<ViewCatalog>> {
        view_catalog(context).ok_or_else(|| {
            user_error(
                INTERNAL_ERROR,
                "the connection has no PostgreSQL view catalog".to_string(),
            )
        })
    }

    /// Require ownership of an existing view for replace, drop and rename.
    ///
    /// Views follow the table DDL rule: the creator or a space administrator
    /// of the view's domain owns it. A cross-domain session is an ordinary
    /// reader even when the namespace is writable in the cluster's domain.
    fn require_view_ownership(
        &self,
        info: &PgViewInfo,
        context: &SessionContext,
    ) -> PgWireResult<()> {
        let Some(acl) = crate::acl::pg_acl(context) else {
            return Ok(());
        };
        let write_domain = self.domain.as_deref().unwrap_or("public");
        if info.domain == write_domain
            && (info.creator == self.user || acl.view().is_domain_admin(&info.domain))
        {
            return Ok(());
        }
        Err(user_error(
            crate::acl::INSUFFICIENT_PRIVILEGE,
            format!("must be owner of view \"{}\"", info.view_name),
        ))
    }

    /// `ALTER TABLE ... OWNER TO`. Returns `None` for every other action so
    /// the ordinary ALTER path keeps handling columns and options.
    async fn change_owner(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Option<Response>> {
        let [AlterTableOperation::OwnerTo { new_owner }] = alter.operations.as_slice()
        else {
            return Ok(None);
        };
        if transaction.is_some() {
            return Err(feature_not_supported(
                "ALTER TABLE ... OWNER TO is not supported inside a transaction block"
                    .to_string(),
            ));
        }
        let Some(table) = self.lookup_target(&alter.name, context)? else {
            if alter.if_exists {
                return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{}\" does not exist", alter.name),
            ));
        };
        let new_owner = match new_owner {
            Owner::Ident(ident) => owner_ident(ident)?,
            Owner::CurrentRole | Owner::CurrentUser | Owner::SessionUser => {
                self.user.clone()
            }
        };

        let catalog = self.views(context)?;
        let view = catalog.refresh_info(&table.schema, &table.table).await;
        if let Some(info) = view {
            self.require_view_ownership(&info, context)?;
            if new_owner == self.user {
                return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
            }
            self.require_owner_target(&info.domain, &new_owner).await?;
            self.commit_view_changes(vec![PgViewChange::SetOwner {
                view_id: info.view_id,
                creator: new_owner.clone(),
            }])
            .await?;
            catalog.set_creator(&table.schema, &table.table, &new_owner);
            return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
        }

        crate::acl::require_table_ddl(
            context,
            &self.database,
            &table.schema,
            table.bare(),
        )?;
        if new_owner == self.user {
            return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
        }
        let info = self
            .client
            .get_table_info_by_schema_and_table_name(
                table.bare(),
                &self.database,
                &table.schema,
            )
            .await
            .map_err(|error| {
                user_error("XX000", format!("reading table metadata: {error}"))
            })?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                )
            })?;
        self.require_owner_target(&info.domain, &new_owner).await?;
        match self
            .client
            .alter_table_owner(&info.table_id, &info.creator, &new_owner)
            .await
        {
            Ok(()) => Ok(Some(Response::Execution(Tag::new("ALTER TABLE")))),
            Err(LakeSoulMetaDataError::CommitConflict(message)) => {
                Err(user_error("40001", message))
            }
            Err(LakeSoulMetaDataError::NotFound(message)) => {
                Err(user_error(UNDEFINED_TABLE, message))
            }
            Err(error) => Err(user_error(
                "XX000",
                format!("changing the table owner failed: {error}"),
            )),
        }
    }

    /// The new owner must be an enabled user of the object's domain. Public
    /// domains and legacy directories without `domain_user` keep the old
    /// behaviour.
    async fn require_owner_target(&self, domain: &str, owner: &str) -> PgWireResult<()> {
        if matches!(domain, "public" | "lake-public") {
            return Ok(());
        }
        let directory = self.client.has_user_directory().await.map_err(|error| {
            user_error("XX000", format!("reading the user directory: {error}"))
        })?;
        if !directory {
            return Ok(());
        }
        let member =
            self.client
                .is_domain_user(domain, owner)
                .await
                .map_err(|error| {
                    user_error("XX000", format!("reading the user directory: {error}"))
                })?;
        if member {
            Ok(())
        } else {
            Err(user_error(
                "42704",
                format!("role \"{owner}\" does not exist"),
            ))
        }
    }

    /// A persistent view and a table share one PostgreSQL namespace.
    fn ensure_no_view(
        &self,
        table: &PgName,
        context: &SessionContext,
    ) -> PgWireResult<()> {
        if self.views(context)?.exists(&table.schema, &table.table)
            || crate::pg_index::index_catalog(context)
                .is_some_and(|indexes| indexes.name_in_use(&table.schema, &table.table))
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        Ok(())
    }

    /// Normalize a view's output names. A `CREATE VIEW v (a, b)` column list
    /// renames the SELECT output; otherwise identifiers are folded the way
    /// table columns are.
    fn view_output_schema(
        &self,
        create: &CreateView,
        schema: &Schema,
    ) -> PgWireResult<Schema> {
        if !create.columns.is_empty() && create.columns.len() != schema.fields().len() {
            return Err(user_error(
                SYNTAX_ERROR,
                format!(
                    "CREATE VIEW specifies {} column names but the query returns \
                     {} columns",
                    create.columns.len(),
                    schema.fields().len()
                ),
            ));
        }
        let mut names = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let ident = match create.columns.get(index) {
                Some(column) => {
                    if column.data_type.is_some() || column.options.is_some() {
                        return Err(feature_not_supported(format!(
                            "view column \"{}\" with a data type or column options \
                             is not supported",
                            column.name
                        )));
                    }
                    &column.name
                }
                None => &Ident::new(field.name()),
            };
            let name = normalize_column_ident(ident)?;
            if let Some(existing) = names
                .iter()
                .find(|existing: &&String| column_names_collide(existing, &name))
            {
                return Err(user_error(
                    DUPLICATE_COLUMN,
                    format!(
                        "column \"{name}\" collides with column \"{existing}\" in \
                         the view output"
                    ),
                ));
            }
            names.push(name);
        }
        let fields = schema
            .fields()
            .iter()
            .zip(names)
            .map(|(field, name)| {
                // A CTAS target is a stored table, not a query: view types
                // (`Utf8View` and friends) are an execution detail and the
                // LakeSoul writer, including primary-key hashing, expects the
                // normalized Arrow type.
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_name(name)
                        .with_data_type(
                            lakesoul_io::helpers::transform::normalize_data_type_for_java(
                                field.data_type(),
                            ),
                        )
                        .with_metadata(field.metadata().clone()),
                )
            })
            .collect::<Vec<_>>();
        Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    /// PostgreSQL's `ALTER VIEW name AS query` is the same definition update
    /// as `CREATE OR REPLACE VIEW`; sqlparser models it separately because it
    /// also accepts a new column list. Build the equivalent `CreateView` so
    /// the existing ownership and schema-compatibility checks apply.
    fn alter_view_as_create(
        name: ObjectName,
        columns: &[Ident],
        query: Box<Query>,
        with_options: &[SqlOption],
    ) -> PgWireResult<CreateView> {
        if !with_options.is_empty() {
            return Err(feature_not_supported(
                "ALTER VIEW ... WITH (...) options are not supported".to_string(),
            ));
        }
        Ok(CreateView {
            or_alter: false,
            or_replace: true,
            materialized: false,
            secure: false,
            name,
            name_before_not_exists: false,
            columns: columns
                .iter()
                .map(|column| ViewColumnDef {
                    name: column.clone(),
                    data_type: None,
                    options: None,
                })
                .collect(),
            query,
            options: CreateTableOptions::None,
            cluster_by: Vec::new(),
            comment: None,
            with_no_schema_binding: false,
            if_not_exists: false,
            temporary: false,
            copy_grants: false,
            to: None,
            params: None,
        })
    }

    fn reject_unsupported_view(create: &CreateView) -> PgWireResult<()> {
        for (flag, clause) in [
            (create.or_alter, "CREATE OR ALTER VIEW"),
            (create.materialized, "CREATE MATERIALIZED VIEW"),
            (create.temporary, "CREATE TEMPORARY VIEW"),
            (create.secure, "CREATE SECURE VIEW"),
            (create.with_no_schema_binding, "WITH NO SCHEMA BINDING"),
            (create.copy_grants, "COPY GRANTS"),
        ] {
            if flag {
                return Err(feature_not_supported(format!("{clause} is not supported")));
            }
        }
        if !matches!(create.options, CreateTableOptions::None)
            || !create.cluster_by.is_empty()
            || create.comment.is_some()
            || create.params.is_some()
            || create.to.is_some()
        {
            return Err(feature_not_supported(
                "view options, clustering, comments and parameters are not supported"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn view_schemas_compatible(old: &Schema, new: &Schema) -> bool {
        new.fields().len() >= old.fields().len()
            && old.fields().iter().zip(new.fields()).all(|(old, new)| {
                old.name() == new.name() && old.data_type() == new.data_type()
            })
    }

    async fn commit_view_changes(&self, views: Vec<PgViewChange>) -> PgWireResult<()> {
        let changes = MetadataChangeSet {
            views,
            ..Default::default()
        };
        self.client
            .commit_metadata_transaction(changes)
            .await
            .map_err(|error| match &error {
                LakeSoulMetaDataError::PostgresError(pg)
                    if pg.code() == Some(&SqlState::UNIQUE_VIOLATION) =>
                {
                    user_error(
                        DUPLICATE_TABLE,
                        "a relation with this name already exists".to_string(),
                    )
                }
                other => {
                    user_error("XX000", format!("publishing a view failed: {other}"))
                }
            })?;
        Ok(())
    }

    async fn create_view(
        &self,
        create: &CreateView,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        Self::reject_unsupported_view(create)?;
        crate::acl::require_namespace_write(context, &self.database)?;
        let table = self.create_target(&create.name, context)?;
        crate::acl::require_schema_create(context, &self.database, &table.schema)?;
        let catalog = self.views(context)?;
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let key = table.qualified();
        let (pending_view, pending_hidden) =
            transaction.map_or((None, false), |transaction| {
                transaction.lock().as_ref().map_or((None, false), |state| {
                    (
                        state.catalog.view_info(&key),
                        state.catalog.is_view_hidden(&key),
                    )
                })
            });
        let existing = if pending_hidden {
            None
        } else {
            catalog
                .refresh_info(&table.schema, &table.table)
                .await
                .or(pending_view)
        };
        let index_name_taken = crate::pg_index::index_catalog(context)
            .is_some_and(|indexes| indexes.name_in_use(&table.schema, &table.table));
        if (schema_provider.table_exist(table.bare()) || index_name_taken)
            && existing.is_none()
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        if let Some(existing) = &existing {
            if create.if_not_exists {
                return Ok(Response::Execution(Tag::new("CREATE VIEW")));
            }
            if !create.or_replace {
                return Err(user_error(
                    DUPLICATE_TABLE,
                    format!("relation \"{table}\" already exists"),
                ));
            }
            self.require_view_ownership(existing, context)?;
        }

        let definition = create.query.to_string();
        let plan = context
            .state()
            .create_logical_plan(&definition)
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
        let data = DataFrame::new(context.state(), plan);
        let schema = self.view_output_schema(create, data.schema().as_arrow())?;
        let original: Vec<String> = data
            .schema()
            .as_arrow()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let mut data = data;
        for (index, old) in original.iter().enumerate() {
            let new = schema.field(index).name();
            if old != new {
                data = data
                    .with_column_renamed(old, new)
                    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
            }
        }
        let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(
            ViewTable::new(data.logical_plan().clone(), Some(definition.clone())),
        );
        if let Some(existing) = &existing
            && let Some(old_schema) = view_schema(existing)
            && !Self::view_schemas_compatible(&old_schema, &schema)
        {
            return Err(user_error(
                INVALID_TABLE_DEFINITION,
                format!(
                    "CREATE OR REPLACE VIEW \"{table}\" changes the output \
                     column names or types; drop the view first"
                ),
            ));
        }
        let (table_schema, ipc, hash) = schema_to_metadata_parts(&schema);
        let info = PgViewInfo {
            view_id: existing
                .as_ref()
                .map(|view| view.view_id.clone())
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
            view_namespace: self.database.clone(),
            view_schema: table.schema.clone(),
            view_name: table.table.clone(),
            definition,
            table_schema,
            table_schema_arrow_ipc: ipc,
            table_schema_arrow_ipc_json_hash: hash,
            domain: self.domain.clone().unwrap_or_else(|| "public".to_string()),
            creator: self.user.clone(),
        };
        let change = if existing.is_some() {
            PgViewChange::Replace(info.clone())
        } else {
            PgViewChange::Create(info.clone())
        };
        if let Some(transaction) = transaction {
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while CREATE VIEW was running"
                        .to_string(),
                ));
            };
            state.ddl.views.push(change);
            state.catalog.register_view(key, provider, info);
        } else {
            self.commit_view_changes(vec![change]).await?;
            catalog
                .install(info)
                .await
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
        }
        Ok(Response::Execution(Tag::new("CREATE VIEW")))
    }

    async fn drop_view(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        let catalog = self.views(context)?;
        let mut targets: Vec<(PgName, PgViewInfo)> = Vec::new();
        for name in names {
            let Some(table) = self.lookup_target(name, context)? else {
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("view \"{name}\" does not exist"),
                ));
            };
            if targets.iter().any(|(existing, _)| existing == &table) {
                continue;
            }
            let key = table.qualified();
            let (pending, hidden) = transaction.map_or((None, false), |transaction| {
                transaction.lock().as_ref().map_or((None, false), |state| {
                    (
                        state.catalog.view_info(&key),
                        state.catalog.is_view_hidden(&key),
                    )
                })
            });
            let info = if hidden {
                None
            } else {
                catalog
                    .refresh_info(&table.schema, &table.table)
                    .await
                    .or(pending)
            };
            let Some(info) = info else {
                if self
                    .schema_provider(context, &table.schema)?
                    .table_exist(table.bare())
                {
                    return Err(user_error(
                        WRONG_OBJECT_TYPE,
                        format!("\"{table}\" is not a view"),
                    ));
                }
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("view \"{table}\" does not exist"),
                ));
            };
            self.require_view_ownership(&info, context)?;
            targets.push((table, info));
        }
        if let Some(transaction) = transaction {
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while DROP VIEW was running".to_string(),
                ));
            };
            for (table, info) in &targets {
                if !state.ddl.discard_view_changes(&info.view_id) {
                    state.ddl.views.push(PgViewChange::Drop {
                        view_id: info.view_id.clone(),
                    });
                }
                state.catalog.hide_view(table.qualified());
            }
        } else {
            self.commit_view_changes(
                targets
                    .iter()
                    .map(|(_, info)| PgViewChange::Drop {
                        view_id: info.view_id.clone(),
                    })
                    .collect(),
            )
            .await?;
            for (table, _) in &targets {
                catalog.remove(&table.schema, &table.table);
            }
        }
        Ok(Response::Execution(Tag::new("DROP VIEW")))
    }

    /// `ALTER TABLE <relation> SET SCHEMA <schema>` (rewritten to the
    /// `lakesoul_move_to_schema` option by [`rewrite_move_to_schema`]).
    /// Returns `None` for every other `ALTER TABLE`.
    async fn move_relation_to_schema(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Option<Response>> {
        let Some(new_schema) = move_to_schema_option(alter)? else {
            return Ok(None);
        };
        validate_schema_name(&new_schema)?;
        let Some(table) = self.lookup_target(&alter.name, context)? else {
            if alter.if_exists {
                crate::alter::notice(
                    client,
                    format!("relation \"{}\" does not exist, skipping", alter.name),
                )
                .await?;
                return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{}\" does not exist", alter.name),
            ));
        };
        // The target schema must exist and be a real PG schema. A schema
        // created in this block resolves through the pending overlay.
        if self
            .live_schema_entry(context, &new_schema)
            .await?
            .is_none()
        {
            return Err(user_error(
                INVALID_SCHEMA_NAME,
                format!("schema \"{new_schema}\" does not exist"),
            ));
        }
        let views = self.views(context)?;
        let key = table.qualified();
        let pending_view = transaction.and_then(|transaction| {
            transaction
                .lock()
                .as_ref()
                .and_then(|state| state.catalog.view_info(&key))
        });
        let view_info = if pending_view.is_some() {
            pending_view
        } else {
            views.refresh_info(&table.schema, &table.table).await
        };
        if let Some(info) = view_info {
            self.move_view_to_schema(
                &table,
                info,
                &new_schema,
                context,
                transaction,
                &views,
            )
            .await?;
        } else {
            let exists = self
                .schema_provider(context, &table.schema)?
                .table(table.bare())
                .await
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?
                .is_some();
            if !exists {
                if alter.if_exists {
                    crate::alter::notice(
                        client,
                        format!("relation \"{}\" does not exist, skipping", alter.name),
                    )
                    .await?;
                    return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{}\" does not exist", alter.name),
                ));
            }
            self.move_table_to_schema(&table, &new_schema, context, transaction)
                .await?;
        }
        Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))))
    }

    /// Whether `schema.name` already names a relation in the target schema.
    /// Staged creates/views and drops of the open block are folded in.
    async fn relation_exists_for_move(
        &self,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
        schema: &str,
        name: &str,
    ) -> PgWireResult<bool> {
        let key = crate::ddl_transaction::pending_key(schema, name);
        if let Some(transaction) = transaction {
            let block = transaction.lock();
            if let Some(state) = block.as_ref() {
                if state.catalog.table(&key).is_some()
                    || state.catalog.view(&key).is_some()
                {
                    return Ok(true);
                }
                if state.catalog.is_hidden(&key) || state.catalog.is_view_hidden(&key) {
                    // Dropped earlier in this block; the name is free again.
                    return Ok(false);
                }
            }
        }
        if crate::pg_index::index_catalog(context)
            .is_some_and(|indexes| indexes.name_in_use(schema, name))
        {
            return Ok(true);
        }
        let table = self
            .client
            .get_table_info_by_schema_and_table_name(name, &self.database, schema)
            .await
            .map_err(|error| {
                user_error(INTERNAL_ERROR, format!("reading table metadata: {error}"))
            })?;
        if table.is_some() {
            return Ok(true);
        }
        let views = self
            .client
            .list_pg_views(&self.database)
            .await
            .map_err(|error| {
                user_error(INTERNAL_ERROR, format!("reading view metadata: {error}"))
            })?;
        Ok(views.iter().any(|view| {
            view.view_schema == schema && view.view_name.eq_ignore_ascii_case(name)
        }))
    }

    async fn move_table_to_schema(
        &self,
        old: &PgName,
        new_schema: &str,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<()> {
        let old_key = old.qualified();
        let new_key = PgName::new(new_schema, old.table.clone()).qualified();
        let (pending_create, pending_info) = transaction.map_or((false, None), |tx| {
            tx.lock().as_ref().map_or((false, None), |state| {
                (
                    state.ddl.creates.contains_key(&old_key),
                    state.ddl.table_info(&old_key),
                )
            })
        });
        if !pending_create {
            crate::acl::require_table_ddl(
                context,
                &self.database,
                &old.schema,
                old.bare(),
            )?;
        }
        crate::acl::require_schema_create(context, &self.database, new_schema)?;
        if old.schema == new_schema {
            return Ok(());
        }
        if self
            .relation_exists_for_move(context, transaction, new_schema, old.bare())
            .await?
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{new_key}\" already exists"),
            ));
        }
        let provider = self
            .schema_provider(context, &old.schema)?
            .table(old.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{old}\" does not exist"),
                )
            })?;
        let provider_any: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider_any.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "ALTER TABLE on \"{old}\" is not supported: it is a foreign \
                 table, whose definition belongs to its remote server"
            )));
        };
        let current = match pending_info {
            Some(info) => info,
            None => provider
                .primary_table_info()
                .await
                .map_err(|error| crate::alter::publish_error(old.bare(), error))?,
        };
        let update = TableDefinitionUpdate {
            pg_schema: Some(new_schema.to_string()),
            ..Default::default()
        };
        let final_info = crate::ddl_transaction::apply_update(&current, &update);
        if let Some(transaction) = transaction {
            let options = LakeSoulProviderOptions::from_session(&context.state());
            let rebuilt = provider
                .with_pending_table_info(options, Arc::new(final_info.clone()))
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!(
                            "rebuilding table \"{old}\" after SET SCHEMA failed: {error}"
                        ),
                    )
                })?;
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while SET SCHEMA was running"
                        .to_string(),
                ));
            };
            state.ddl.comments_changed |= crate::comment::table_has_comments(&current);
            state
                .ddl
                .move_table(&old_key, &new_key, new_schema, current);
            if pending_create && state.pending_acl.created.remove(&old_key) {
                state.pending_acl.created.insert(new_key.clone());
            }
            state.catalog.hide(old_key);
            state.catalog.register(new_key, Arc::new(rebuilt));
        } else {
            self.client
                .alter_table_definition(&current, &update)
                .await
                .map_err(|error| match error {
                    LakeSoulMetaDataError::AlreadyExists(message) => {
                        user_error(DUPLICATE_TABLE, message)
                    }
                    LakeSoulMetaDataError::CommitConflict(message) => {
                        user_error("40001", message)
                    }
                    LakeSoulMetaDataError::NotFound(message) => {
                        user_error(UNDEFINED_TABLE, message)
                    }
                    other => user_error(
                        INTERNAL_ERROR,
                        format!("moving table \"{old}\": {other}"),
                    ),
                })?;
            self.refresh_after_relation_move(context, old, new_schema, &final_info)
                .await;
        }
        Ok(())
    }

    async fn move_view_to_schema(
        &self,
        old: &PgName,
        mut info: PgViewInfo,
        new_schema: &str,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
        views: &Arc<ViewCatalog>,
    ) -> PgWireResult<()> {
        self.require_view_ownership(&info, context)?;
        crate::acl::require_schema_create(context, &self.database, new_schema)?;
        if old.schema == new_schema {
            return Ok(());
        }
        let new_key = PgName::new(new_schema, old.table.clone()).qualified();
        if self
            .relation_exists_for_move(context, transaction, new_schema, old.bare())
            .await?
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{new_key}\" already exists"),
            ));
        }
        let old_key = old.qualified();
        if let Some(transaction) = transaction {
            let provider = views
                .table(&old.schema, &old.table)
                .or_else(|| {
                    transaction
                        .lock()
                        .as_ref()
                        .and_then(|state| state.catalog.view(&old_key))
                })
                .ok_or_else(|| {
                    user_error(
                        INTERNAL_ERROR,
                        format!("the provider of view \"{old}\" is missing"),
                    )
                })?;
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while SET SCHEMA was running"
                        .to_string(),
                ));
            };
            info.view_schema = new_schema.to_string();
            state.ddl.views.push(PgViewChange::SetSchema {
                view_id: info.view_id.clone(),
                new_schema: new_schema.to_string(),
            });
            state.catalog.hide_view(old_key);
            state.catalog.register_view(new_key, provider, info);
        } else {
            self.commit_view_changes(vec![PgViewChange::SetSchema {
                view_id: info.view_id.clone(),
                new_schema: new_schema.to_string(),
            }])
            .await?;
            info.view_schema = new_schema.to_string();
            if let Err(error) = views.load_all().await {
                tracing::warn!(%error, "reloading views after SET SCHEMA failed");
            }
            if let Some(comments) = crate::comment::comment_catalog(context)
                && let Err(error) = comments.refresh().await
            {
                tracing::warn!(%error, "reloading comments after SET SCHEMA failed");
            }
            if let Err(error) = self.catalog_snapshot.refresh().await {
                tracing::warn!(%error, "catalog refresh after SET SCHEMA failed");
            }
        }
        Ok(())
    }

    /// Refresh the session catalogs after a non-transactional relation move.
    async fn refresh_after_relation_move(
        &self,
        context: &SessionContext,
        old: &PgName,
        new_schema: &str,
        info: &TableInfo,
    ) {
        if let Err(error) = crate::catalog::refresh_pg_schemas(
            context,
            &self.database,
            &self.catalog_snapshot,
        )
        .await
        {
            tracing::warn!(%error, "refreshing schemas after SET SCHEMA failed");
        }
        crate::catalog::refresh_pg_schema_tables(
            context,
            &self.database,
            &[old.schema.as_str(), new_schema],
        )
        .await;
        if old.schema == PUBLIC_SCHEMA || new_schema == PUBLIC_SCHEMA {
            lakesoul_datafusion::catalog::invalidate_table(&self.database, old.bare());
        }
        self.remove_table_comments(context, old);
        self.upsert_table_comments(context, info);
    }

    /// Rename a view through `ALTER TABLE <view> RENAME TO <new>`. Returns
    /// `None` when the target is not a view, so the ordinary `ALTER TABLE`
    /// path can report its own refusal.
    async fn rename_view(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Option<Response>> {
        let [AlterTableOperation::RenameTable { table_name }] =
            alter.operations.as_slice()
        else {
            return Ok(None);
        };
        let table = self.target(&alter.name, context)?;
        let catalog = self.views(context)?;
        let key = table.qualified();
        let pending = transaction.and_then(|transaction| {
            transaction
                .lock()
                .as_ref()
                .and_then(|state| state.catalog.view_info(&key))
        });
        let Some(info) = catalog
            .refresh_info(&table.schema, &table.table)
            .await
            .or(pending)
        else {
            return Ok(None);
        };
        self.require_view_ownership(&info, context)?;
        if transaction.is_some() && catalog.table(&table.schema, &table.table).is_none() {
            // The view was created by another connection after this catalog
            // loaded; a rename needs its provider to move the local entry.
            let _ = catalog.load_all().await;
        }
        let new_name = match table_name {
            RenameTableNameKind::As(name) | RenameTableNameKind::To(name) => name,
        };
        let new_table_name = new_name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .ok_or_else(|| {
                user_error(
                    INVALID_TABLE_DEFINITION,
                    "invalid rename target".to_string(),
                )
            })?;
        let new_table =
            PgName::new(table.schema.clone(), normalize_ident(new_table_name)?);
        if new_table == table {
            return Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))));
        }
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let new_key = new_table.qualified();
        let (pending_new, new_hidden) =
            transaction.map_or((None, false), |transaction| {
                transaction.lock().as_ref().map_or((None, false), |state| {
                    (
                        state.catalog.view_info(&new_key),
                        state.catalog.is_view_hidden(&new_key),
                    )
                })
            });
        if schema_provider.table_exist(new_table.bare())
            || (catalog.exists(&new_table.schema, &new_table.table) && !new_hidden)
            || pending_new.is_some()
            || crate::pg_index::index_catalog(context).is_some_and(|indexes| {
                indexes.name_in_use(&new_table.schema, &new_table.table)
            })
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{new_table}\" already exists"),
            ));
        }
        if let Some(transaction) = transaction {
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while RENAME VIEW was running"
                        .to_string(),
                ));
            };
            let provider = catalog
                .table(&table.schema, &table.table)
                .or_else(|| state.catalog.view(&key))
                .ok_or_else(|| {
                    user_error(
                        INTERNAL_ERROR,
                        format!("the provider of view \"{table}\" is missing"),
                    )
                })?;
            let mut info = info;
            info.view_name = new_table.table.clone();
            state.ddl.views.push(PgViewChange::Rename {
                view_id: info.view_id.clone(),
                new_name: new_table.table.clone(),
            });
            state.catalog.hide_view(key);
            state.catalog.register_view(new_key, provider, info);
        } else {
            self.commit_view_changes(vec![PgViewChange::Rename {
                view_id: info.view_id,
                new_name: new_table.table.clone(),
            }])
            .await?;
            catalog.rename(&table.schema, &table.table, &new_table.table);
        }
        Ok(Some(Response::Execution(Tag::new("ALTER TABLE"))))
    }

    async fn alter_schema(
        &self,
        alter: &AlterSchema,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        if alter.if_exists {
            return Err(feature_not_supported(
                "ALTER SCHEMA IF EXISTS is not supported by PostgreSQL".to_string(),
            ));
        }
        let schema = simple_object_name(&alter.name, "ALTER SCHEMA")?;
        validate_schema_name(&schema)?;
        if schema == PUBLIC_SCHEMA {
            return Err(feature_not_supported(
                "cannot alter the public schema".to_string(),
            ));
        }
        let [operation] = alter.operations.as_slice() else {
            return Err(feature_not_supported(
                "ALTER SCHEMA accepts one RENAME or OWNER TO operation".to_string(),
            ));
        };
        let Some(published) = self.live_schema_entry(context, &schema).await? else {
            return Err(user_error(
                INVALID_SCHEMA_NAME,
                format!("schema \"{schema}\" does not exist"),
            ));
        };
        crate::acl::require_schema_ddl(context, &self.database, &schema)?;

        match operation {
            AlterSchemaOperation::Rename { name } => {
                let new_schema = simple_object_name(name, "ALTER SCHEMA RENAME")?;
                validate_schema_name(&new_schema)?;
                if new_schema == schema {
                    return Err(user_error(
                        DUPLICATE_SCHEMA,
                        format!("schema \"{schema}\" already exists"),
                    ));
                }
                if self
                    .live_schema_entry(context, &new_schema)
                    .await?
                    .is_some()
                {
                    return Err(user_error(
                        DUPLICATE_SCHEMA,
                        format!("schema \"{new_schema}\" already exists"),
                    ));
                }
                if let Some(transaction) = transaction {
                    self.stage_schema_rename(
                        &schema,
                        &new_schema,
                        published,
                        context,
                        transaction,
                    )
                    .await?;
                } else {
                    let changes = MetadataChangeSet {
                        schemas: vec![PgSchemaChange::Rename {
                            namespace: self.database.clone(),
                            schema: schema.clone(),
                            new_schema: new_schema.clone(),
                        }],
                        ..Default::default()
                    };
                    self.client
                        .commit_metadata_transaction(changes)
                        .await
                        .map_err(|error| match &error {
                            LakeSoulMetaDataError::AlreadyExists(_) => user_error(
                                DUPLICATE_SCHEMA,
                                format!("schema \"{new_schema}\" already exists"),
                            ),
                            LakeSoulMetaDataError::NotFound(_) => user_error(
                                INVALID_SCHEMA_NAME,
                                format!("schema \"{schema}\" does not exist"),
                            ),
                            _ => user_error(
                                INTERNAL_ERROR,
                                format!("renaming schema \"{schema}\": {error}"),
                            ),
                        })?;
                    if let Err(error) = crate::catalog::refresh_pg_schemas(
                        context,
                        &self.database,
                        &self.catalog_snapshot,
                    )
                    .await
                    {
                        tracing::warn!(
                            %error,
                            "refreshing schemas after ALTER SCHEMA failed"
                        );
                    }
                    if let Some(schemas) = self.schema_catalog(context) {
                        schemas.remove(&schema);
                        schemas.upsert(&new_schema, published);
                    }
                    if let Some(views) = crate::view_catalog::view_catalog(context)
                        && let Err(error) = views.load_all().await
                    {
                        tracing::warn!(%error, "reloading views after ALTER SCHEMA failed");
                    }
                    if let Some(comments) = crate::comment::comment_catalog(context)
                        && let Err(error) = comments.refresh().await
                    {
                        tracing::warn!(
                            %error,
                            "reloading comments after ALTER SCHEMA failed"
                        );
                    }
                    if let Some(indexes) = crate::pg_index::index_catalog(context)
                        && let Err(error) = indexes.refresh().await
                    {
                        tracing::warn!(%error, "reloading indexes after ALTER SCHEMA failed");
                    }
                }
            }
            AlterSchemaOperation::OwnerTo { owner } => {
                let owner = self.resolve_owner(context, owner)?;
                self.require_assignable_role(context, &owner).await?;
                if owner == published.creator {
                    return Ok(Response::Execution(Tag::new("ALTER SCHEMA")));
                }
                if let Some(transaction) = transaction {
                    let mut block = transaction.lock();
                    let Some(state) = block.as_mut() else {
                        return Err(user_error(
                            INTERNAL_ERROR,
                            "the transaction block ended while ALTER SCHEMA was running"
                                .to_string(),
                        ));
                    };
                    state.ddl.record_schema_owner(&schema, owner, published);
                } else {
                    let changes = MetadataChangeSet {
                        schemas: vec![PgSchemaChange::SetOwner {
                            namespace: self.database.clone(),
                            schema: schema.clone(),
                            creator: owner.clone(),
                        }],
                        ..Default::default()
                    };
                    self.client
                        .commit_metadata_transaction(changes)
                        .await
                        .map_err(|error| {
                            user_error(
                                INTERNAL_ERROR,
                                format!("altering owner of schema \"{schema}\": {error}"),
                            )
                        })?;
                    if let Some(schemas) = self.schema_catalog(context) {
                        if schemas.published_entry(&schema).is_some() {
                            schemas.set_owner(&schema, owner.clone());
                        } else {
                            schemas.upsert(
                                &schema,
                                SchemaEntry {
                                    creator: owner,
                                    ..published
                                },
                            );
                        }
                    }
                }
            }
            other => {
                return Err(feature_not_supported(format!(
                    "ALTER SCHEMA operation {other} is not supported"
                )));
            }
        }
        Ok(Response::Execution(Tag::new("ALTER SCHEMA")))
    }

    fn resolve_owner(
        &self,
        context: &SessionContext,
        owner: &Owner,
    ) -> PgWireResult<String> {
        match owner {
            Owner::Ident(ident) => normalize_ident(ident),
            Owner::CurrentRole | Owner::CurrentUser => Ok(self.effective_user(context)),
            Owner::SessionUser => Ok(self.user.clone()),
        }
    }

    async fn stage_schema_rename(
        &self,
        schema: &str,
        new_schema: &str,
        published: SchemaEntry,
        context: &SessionContext,
        transaction: &crate::transaction::SharedTransaction,
    ) -> PgWireResult<()> {
        let options = LakeSoulProviderOptions::from_session(&context.state());
        let provider = self.schema_provider(context, schema)?;
        let mut tables = Vec::new();
        for name in provider.table_names() {
            let Some(table) = provider
                .table(&name)
                .await
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            else {
                continue;
            };
            let Some(lake) = table.as_ref().downcast_ref::<LakeSoulTableProvider>()
            else {
                // Views and foreign tables keep their own provider path.
                continue;
            };
            let mut info = lake.table_info().as_ref().clone();
            info.pg_schema = new_schema.to_string();
            let rebuilt = lake
                .with_pending_table_info(options.clone(), Arc::new(info))
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!(
                            "rebuilding table \"{name}\" after ALTER SCHEMA: {error}"
                        ),
                    )
                })?;
            tables.push((
                name,
                Arc::new(rebuilt) as Arc<dyn datafusion::catalog::TableProvider>,
            ));
        }
        let mut views = Vec::new();
        if let Some(catalog) = crate::view_catalog::view_catalog(context) {
            for info in catalog
                .infos()
                .into_iter()
                .filter(|info| info.view_schema == schema)
            {
                let provider = catalog.provider_for(&info).await.map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!(
                            "rebuilding view \"{}\" after ALTER SCHEMA: {error}",
                            info.view_name
                        ),
                    )
                })?;
                let mut info = info;
                info.view_schema = new_schema.to_string();
                views.push((info.view_name.clone(), provider, info));
            }
        }

        let mut block = transaction.lock();
        let Some(state) = block.as_mut() else {
            return Err(user_error(
                INTERNAL_ERROR,
                "the transaction block ended while ALTER SCHEMA was running".to_string(),
            ));
        };
        state.catalog.rename_schema(schema, new_schema);
        state.catalog.hide_schema(schema.to_string());
        if state.catalog.schema(new_schema).is_none() {
            let catalog = context
                .state()
                .catalog_list()
                .catalog(&self.database)
                .and_then(|catalog| {
                    catalog
                        .as_ref()
                        .downcast_ref::<crate::catalog::PgLakeSoulCatalog>()
                        .map(|catalog| catalog.build_pg_schema(new_schema))
                })
                .ok_or_else(|| {
                    user_error(
                        INTERNAL_ERROR,
                        "the connection catalog is not a LakeSoul catalog".to_string(),
                    )
                })?;
            state
                .catalog
                .register_schema(new_schema.to_string(), catalog);
        }
        for (name, provider) in tables {
            state.catalog.register(
                crate::ddl_transaction::pending_key(new_schema, &name),
                provider,
            );
        }
        for (name, provider, info) in views {
            state.catalog.register_view(
                crate::ddl_transaction::pending_key(new_schema, &name),
                provider,
                info,
            );
        }
        state.ddl.rename_pending_relations(schema, new_schema);
        state
            .ddl
            .record_schema_rename(schema, new_schema, published);
        Ok(())
    }

    async fn create_schema(
        &self,
        if_not_exists: bool,
        schema_name: &SchemaName,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        crate::acl::require_namespace_write(context, &self.database)?;
        let (creator, domain) = self.schema_owner(context);
        let (name, owner) = schema_target(schema_name, &creator)?;
        self.require_assignable_role(context, &owner).await?;
        let catalog = context
            .state()
            .catalog_list()
            .catalog(&self.database)
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("database \"{}\" does not exist", self.database),
                )
            })?;
        let catalog = catalog
            .as_ref()
            .downcast_ref::<crate::catalog::PgLakeSoulCatalog>()
            .ok_or_else(|| {
                user_error(
                    INTERNAL_ERROR,
                    "the connection catalog is not a LakeSoul catalog".to_string(),
                )
            })?;

        // `public`, virtual schemas and an already staged create all resolve
        // here. A live registry read covers a peer's create that happened
        // after this connection's last snapshot refresh.
        if catalog.schema(&name).is_some() {
            if if_not_exists {
                return Ok(Response::Execution(Tag::new("CREATE SCHEMA")));
            }
            return Err(user_error(
                DUPLICATE_SCHEMA,
                format!("schema \"{name}\" already exists"),
            ));
        }

        if let Some(transaction) = transaction {
            // A schema dropped earlier in this block is gone for the block even
            // though its registry row is still present until COMMIT.
            let pending_drop = {
                let block = transaction.lock();
                block
                    .as_ref()
                    .is_some_and(|state| state.catalog.is_schema_hidden(&name))
            };
            let registered = if pending_drop {
                false
            } else {
                self.client
                    .list_pg_schemas(&self.database)
                    .await
                    .map_err(|error| {
                        user_error(INTERNAL_ERROR, format!("reading schemas: {error}"))
                    })?
                    .iter()
                    .any(|schema| schema == &name)
            };
            if registered {
                if if_not_exists {
                    catalog.register_pg_schema(&name);
                    return Ok(Response::Execution(Tag::new("CREATE SCHEMA")));
                }
                return Err(user_error(
                    DUPLICATE_SCHEMA,
                    format!("schema \"{name}\" already exists"),
                ));
            }
            let provider = catalog.build_pg_schema(&name);
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while CREATE SCHEMA was running"
                        .to_string(),
                ));
            };
            state
                .catalog
                .register_schema(name.clone(), provider as Arc<dyn SchemaProvider>);
            state.ddl.record_schema_create(
                &name,
                if_not_exists,
                owner.clone(),
                domain.clone(),
            );
        } else {
            let created = self
                .client
                .create_pg_schema_if_not_exists(&self.database, &name, &owner, &domain)
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!("creating schema \"{name}\": {error}"),
                    )
                })?;
            if !created && !if_not_exists {
                return Err(user_error(
                    DUPLICATE_SCHEMA,
                    format!("schema \"{name}\" already exists"),
                ));
            }
            catalog.register_pg_schema(&name);
            if let Some(schemas) = self.schema_catalog(context) {
                schemas.upsert(
                    &name,
                    SchemaEntry {
                        creator: owner,
                        domain: domain.clone(),
                        comment: None,
                    },
                );
            }
            if let Err(error) = self.catalog_snapshot.refresh().await {
                tracing::warn!(%error, "catalog refresh after CREATE SCHEMA failed");
            }
        }
        Ok(Response::Execution(Tag::new("CREATE SCHEMA")))
    }

    async fn drop_schema(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        cascade: bool,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        // A schema is a namespace object; dropping one is DDL on the database,
        // not a read. Namespace write is the upper bound; the per-schema
        // owner/domain check runs below once the target is resolved.
        crate::acl::require_namespace_write(context, &self.database)?;
        let catalog = context
            .state()
            .catalog_list()
            .catalog(&self.database)
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("database \"{}\" does not exist", self.database),
                )
            })?;
        let catalog = catalog
            .as_ref()
            .downcast_ref::<crate::catalog::PgLakeSoulCatalog>()
            .ok_or_else(|| {
                user_error(
                    INTERNAL_ERROR,
                    "the connection catalog is not a LakeSoul catalog".to_string(),
                )
            })?;

        // Resolve and check every name before changing anything, matching
        // PostgreSQL's statement atomicity for `DROP SCHEMA a, b`.
        let mut targets = Vec::with_capacity(names.len());
        let mut live_schemas: Option<Vec<String>> = None;
        for name in names {
            let parts = name_parts(name)?;
            let [schema] = parts.as_slice() else {
                return Err(feature_not_supported(
                    "DROP SCHEMA accepts one schema name".to_string(),
                ));
            };
            validate_schema_name(schema)?;
            if schema == PUBLIC_SCHEMA {
                return Err(feature_not_supported(
                    "cannot drop the public schema".to_string(),
                ));
            }
            let pending_drop = transaction.is_some_and(|transaction| {
                let block = transaction.lock();
                block
                    .as_ref()
                    .is_some_and(|state| state.catalog.is_schema_hidden(schema))
            });
            let exists = if catalog.schema(schema).is_some() {
                true
            } else if pending_drop {
                // Already dropped earlier in this block; the registry row is
                // still present until COMMIT.
                false
            } else {
                // A peer may have registered an empty schema after this
                // connection's last snapshot refresh.
                if live_schemas.is_none() {
                    live_schemas =
                        Some(self.client.list_pg_schemas(&self.database).await.map_err(
                            |error| {
                                user_error(
                                    INTERNAL_ERROR,
                                    format!("reading schemas: {error}"),
                                )
                            },
                        )?);
                }
                live_schemas
                    .as_ref()
                    .is_some_and(|schemas| schemas.iter().any(|name| name == schema))
            };
            if !exists {
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    INVALID_SCHEMA_NAME,
                    format!("schema \"{schema}\" does not exist"),
                ));
            }
            crate::acl::require_schema_ddl(context, &self.database, schema)?;
            // The local provider listing is a snapshot; emptiness must be
            // decided from live metadata plus this block's staged table and
            // view changes, so neither a peer's object nor a table created
            // earlier in the block is orphaned. CASCADE resolves the same
            // objects and stages their drops instead.
            if !cascade {
                let objects =
                    self.schema_objects(schema, transaction)
                        .await
                        .map_err(|error| {
                            user_error(
                                INTERNAL_ERROR,
                                format!("reading schema \"{schema}\": {error}"),
                            )
                        })?;
                if !objects.tables.is_empty()
                    || !objects.views.is_empty()
                    || !objects.created_tables.is_empty()
                    || !objects.created_views.is_empty()
                {
                    return Err(user_error(
                        DEPENDENT_OBJECTS,
                        format!(
                            "cannot drop schema \"{schema}\" because other objects depend on it"
                        ),
                    ));
                }
            }
            targets.push(schema.to_string());
        }
        if targets.is_empty() {
            return Ok(Response::Execution(Tag::new("DROP SCHEMA")));
        }

        if let Some(transaction) = transaction {
            for schema in targets {
                if cascade {
                    self.stage_schema_cascade(&schema, if_exists, transaction)
                        .await?;
                } else {
                    let mut block = transaction.lock();
                    let Some(state) = block.as_mut() else {
                        return Err(user_error(
                            INTERNAL_ERROR,
                            "the transaction block ended while DROP SCHEMA was running"
                                .to_string(),
                        ));
                    };
                    state.catalog.remove_schema(&schema);
                    state.catalog.hide_schema(schema.clone());
                    state.ddl.record_schema_drop(&schema, if_exists);
                }
            }
        } else {
            let mut drops = Vec::new();
            let mut views = Vec::new();
            if cascade {
                for schema in &targets {
                    let objects =
                        self.schema_objects(schema, None).await.map_err(|error| {
                            user_error(
                                INTERNAL_ERROR,
                                format!("reading schema \"{schema}\": {error}"),
                            )
                        })?;
                    drops.extend(objects.tables);
                    views.extend(objects.views.into_iter().map(|view| {
                        PgViewChange::Drop {
                            view_id: view.view_id,
                        }
                    }));
                }
            }
            let changes = MetadataChangeSet {
                drops,
                views,
                schemas: targets
                    .iter()
                    .map(|schema| PgSchemaChange::Drop {
                        namespace: self.database.clone(),
                        schema: schema.clone(),
                        if_exists,
                    })
                    .collect(),
                ..Default::default()
            };
            self.client
                .commit_metadata_transaction(changes)
                .await
                .map_err(|error| match &error {
                    LakeSoulMetaDataError::DependentObjects(_) => {
                        user_error(DEPENDENT_OBJECTS, error.to_string())
                    }
                    LakeSoulMetaDataError::NotFound(_) => {
                        user_error(INVALID_SCHEMA_NAME, error.to_string())
                    }
                    _ => user_error(INTERNAL_ERROR, format!("dropping schemas: {error}")),
                })?;
            for schema in &targets {
                catalog.deregister_pg_schema(schema);
                if let Some(schemas) = self.schema_catalog(context) {
                    schemas.remove(schema);
                }
            }
            if cascade {
                if let Some(views) = crate::view_catalog::view_catalog(context)
                    && let Err(error) = views.load_all().await
                {
                    tracing::warn!(%error, "reloading views after DROP SCHEMA failed");
                }
                if let Some(comments) = crate::comment::comment_catalog(context)
                    && let Err(error) = comments.refresh().await
                {
                    tracing::warn!(%error, "reloading comments after DROP SCHEMA failed");
                }
                if let Some(indexes) = crate::pg_index::index_catalog(context)
                    && let Err(error) = indexes.refresh().await
                {
                    tracing::warn!(%error, "reloading indexes after DROP SCHEMA failed");
                }
            }
            if let Err(error) = self.catalog_snapshot.refresh().await {
                tracing::warn!(%error, "catalog refresh after DROP SCHEMA failed");
            }
        }
        Ok(Response::Execution(Tag::new("DROP SCHEMA")))
    }

    /// The published tables and views of a schema, with the block's staged
    /// creates and drops folded in.
    async fn schema_objects(
        &self,
        schema: &str,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> Result<SchemaObjects, LakeSoulMetaDataError> {
        let published_schema = transaction
            .and_then(|transaction| {
                let block = transaction.lock();
                block.as_ref().and_then(|state| {
                    state
                        .ddl
                        .schema_state(schema)
                        .and_then(|state| state.original.clone())
                })
            })
            .unwrap_or_else(|| schema.to_string());
        let mut tables = self
            .client
            .list_table_infos_by_schema(&self.database, &published_schema)
            .await?;
        if published_schema != schema {
            for table in &mut tables {
                table.pg_schema = schema.to_string();
            }
        }
        let stored_views: std::collections::BTreeMap<String, PgViewInfo> = self
            .client
            .list_pg_views(&self.database)
            .await?
            .into_iter()
            .map(|view| (view.view_id.clone(), view))
            .collect();
        let stored_view_ids: std::collections::HashSet<String> =
            stored_views.keys().cloned().collect();
        let mut all_views = stored_views;
        if published_schema != schema {
            for view in all_views.values_mut() {
                if view.view_schema == published_schema {
                    view.view_schema = schema.to_string();
                }
            }
        }
        let views: Vec<PgViewInfo>;
        let mut created_tables = Vec::new();
        let mut created_views = Vec::new();
        if let Some(transaction) = transaction {
            let block = transaction.lock();
            if let Some(state) = block.as_ref() {
                let prefix = format!("{schema}.");
                // Fold staged drops, moves and replacements into the schema's
                // final object set: a table moved out does not keep the
                // schema dependent, and a table moved in does.
                tables.retain(|table| {
                    !state
                        .ddl
                        .drops
                        .values()
                        .any(|drop| drop.table_id == table.table_id)
                });
                for table in &mut tables {
                    if let Some(alter) = state
                        .ddl
                        .alters
                        .values()
                        .find(|alter| alter.expected.table_id == table.table_id)
                    {
                        *table = alter.final_info.clone();
                    }
                }
                tables.retain(|table| table.pg_schema == schema);
                for alter in state.ddl.alters.values() {
                    if alter.final_info.pg_schema == schema
                        && !state
                            .ddl
                            .drops
                            .values()
                            .any(|drop| drop.table_id == alter.final_info.table_id)
                        && !tables
                            .iter()
                            .any(|table| table.table_id == alter.final_info.table_id)
                    {
                        tables.push(alter.final_info.clone());
                    }
                }
                created_tables = state
                    .ddl
                    .creates
                    .keys()
                    .filter(|key| key.starts_with(&prefix))
                    .cloned()
                    .collect();
                for change in &state.ddl.views {
                    match change {
                        PgViewChange::Create(info) | PgViewChange::Replace(info) => {
                            all_views.insert(info.view_id.clone(), info.clone());
                        }
                        PgViewChange::Rename { view_id, new_name } => {
                            if let Some(view) = all_views.get_mut(view_id) {
                                view.view_name = new_name.clone();
                            }
                        }
                        PgViewChange::SetOwner { view_id, creator } => {
                            if let Some(view) = all_views.get_mut(view_id) {
                                view.creator = creator.clone();
                            }
                        }
                        PgViewChange::SetSchema {
                            view_id,
                            new_schema,
                        } => {
                            if let Some(view) = all_views.get_mut(view_id) {
                                view.view_schema = new_schema.clone();
                            }
                        }
                        PgViewChange::Drop { view_id } => {
                            all_views.remove(view_id);
                        }
                    }
                }
                for view in all_views.values() {
                    if view.view_schema == schema
                        && !stored_view_ids.contains(&view.view_id)
                    {
                        created_views.push(view.view_id.clone());
                    }
                }
            }
        }
        views = all_views
            .into_values()
            .filter(|view| view.view_schema == schema)
            .collect();
        Ok(SchemaObjects {
            tables,
            views,
            created_tables,
            created_views,
        })
    }

    /// Stage the cascade drop of one schema: every published table and view is
    /// dropped, and objects created earlier in the block are removed from the
    /// overlay and their staged data discarded.
    async fn stage_schema_cascade(
        &self,
        schema: &str,
        if_exists: bool,
        transaction: &crate::transaction::SharedTransaction,
    ) -> PgWireResult<()> {
        let objects = self
            .schema_objects(schema, Some(transaction))
            .await
            .map_err(|error| {
                user_error(
                    INTERNAL_ERROR,
                    format!("reading schema \"{schema}\": {error}"),
                )
            })?;
        let mut block = transaction.lock();
        let Some(state) = block.as_mut() else {
            return Err(user_error(
                INTERNAL_ERROR,
                "the transaction block ended while DROP SCHEMA was running".to_string(),
            ));
        };
        for table in objects.tables {
            let key = format!("{schema}.{}", table.table_name);
            if !state.ddl.drops.contains_key(&key) {
                state.ddl.comments_changed |= crate::comment::table_has_comments(&table);
                state.ddl.drops.insert(key, table);
            }
        }
        for key in &objects.created_tables {
            if let Some(create) = state.ddl.creates.remove(key) {
                state
                    .ddl
                    .discarded
                    .insert(create.table_info.table_id.clone());
            }
        }
        let created_views: std::collections::HashSet<&str> =
            objects.created_views.iter().map(String::as_str).collect();
        state
            .ddl
            .alters
            .retain(|key, _| !key.starts_with(&format!("{schema}.")));
        if !objects.views.is_empty() {
            state.ddl.comments_changed = true;
        }
        for view in &objects.views {
            if !state.ddl.views.iter().any(|change| {
                matches!(
                    change,
                    PgViewChange::Drop { view_id } if view_id == &view.view_id
                )
            }) {
                state.ddl.views.push(PgViewChange::Drop {
                    view_id: view.view_id.clone(),
                });
            }
        }
        state.ddl.views.retain(|change| {
            let view_id = match change {
                PgViewChange::Create(info) | PgViewChange::Replace(info) => &info.view_id,
                PgViewChange::Rename { view_id, .. }
                | PgViewChange::SetOwner { view_id, .. }
                | PgViewChange::SetSchema { view_id, .. }
                | PgViewChange::Drop { view_id } => view_id,
            };
            if created_views.contains(view_id.as_str()) {
                return false;
            }
            !objects.views.iter().any(|view| &view.view_id == view_id)
                || matches!(change, PgViewChange::Drop { .. })
        });
        state.catalog.remove_schema(schema);
        state.catalog.hide_schema(schema.to_string());
        state.ddl.record_schema_drop(schema, if_exists);
        Ok(())
    }

    fn upsert_table_comments(&self, context: &SessionContext, info: &TableInfo) {
        if let Some(catalog) = crate::comment::comment_catalog(context) {
            catalog.upsert_table(info);
        }
        // Index names and declarations live in the same table properties.
        if let Some(catalog) = crate::pg_index::index_catalog(context) {
            catalog.upsert_table(info);
        }
    }

    fn remove_table_comments(&self, context: &SessionContext, table: &PgName) {
        if let Some(catalog) = crate::comment::comment_catalog(context) {
            catalog.remove_relation(&table.schema, &table.table);
        }
        if let Some(catalog) = crate::pg_index::index_catalog(context) {
            catalog.remove_relation(&table.schema, &table.table);
        }
    }

    async fn create_table(
        &self,
        create: &CreateTable,
        context: &SessionContext,
    ) -> PgWireResult<Response> {
        let (table, provider) = self.prepare_create(create, context).await?;
        let table_info = provider.table_info().as_ref().clone();
        let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(provider);
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let existed = schema_provider
            .register_table(table.bare().to_string(), provider)
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .is_some();
        if existed && !create.if_not_exists {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        if !existed {
            self.upsert_table_comments(context, &table_info);
        }
        Ok(Response::Execution(Tag::new("CREATE TABLE")))
    }

    /// Stage `CREATE TABLE` in the open block; nothing is published yet.
    async fn create_table_staged(
        &self,
        create: &CreateTable,
        context: &SessionContext,
        transaction: &crate::transaction::SharedTransaction,
    ) -> PgWireResult<Response> {
        let (table, provider) = self.prepare_create(create, context).await?;
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let key = table.qualified();
        if schema_provider.table_exist(table.bare()) {
            if create.if_not_exists {
                return Ok(Response::Execution(Tag::new("CREATE TABLE")));
            }
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        let table_info = provider.table_info().as_ref().clone();
        if transaction
            .lock()
            .as_ref()
            .is_some_and(|state| state.catalog.view_info(&key).is_some())
        {
            return Err(user_error(
                DUPLICATE_TABLE,
                format!("relation \"{table}\" already exists"),
            ));
        }
        let provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(provider.mark_pending_definition());
        let mut block = transaction.lock();
        let Some(state) = block.as_mut() else {
            return Err(user_error(
                INTERNAL_ERROR,
                "the transaction block ended while CREATE TABLE was running".to_string(),
            ));
        };
        // `DROP t; CREATE t` keeps the drop and creates a new table with a
        // new table id; the old table's staged writes stay discarded.
        state.ddl.comments_changed |= crate::comment::table_has_comments(&table_info);
        state.ddl.creates.insert(
            key.clone(),
            crate::ddl_transaction::PendingCreate { table_info },
        );
        state.catalog.register(key.clone(), provider);
        state.pending_acl.created.insert(key);
        Ok(Response::Execution(Tag::new("CREATE TABLE")))
    }

    async fn drop_table(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        context: &SessionContext,
    ) -> PgWireResult<Response> {
        let temp = crate::temp_table::temp_catalog(context);
        // Resolve every name before the first deletion: PostgreSQL leaves the
        // named tables alone when a later name in the same statement fails,
        // and a metadata delete cannot be undone.
        let mut targets: Vec<DropTarget> = Vec::with_capacity(names.len());
        for name in names {
            let Some(target) = self.drop_target(name, context)? else {
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("table \"{name}\" does not exist"),
                ));
            };
            if let DropTarget::Table(table) = &target
                && self.views(context)?.exists(&table.schema, &table.table)
            {
                return Err(user_error(
                    WRONG_OBJECT_TYPE,
                    format!("\"{table}\" is not a table"),
                ));
            }
            let duplicate = targets.iter().any(|existing| match (existing, &target) {
                (DropTarget::Temp(a), DropTarget::Temp(b)) => a == b,
                (DropTarget::Table(a), DropTarget::Table(b)) => a == b,
                _ => false,
            });
            if !duplicate {
                targets.push(target);
            }
        }
        if !if_exists {
            for target in &targets {
                let exists = match target {
                    DropTarget::Temp(table) => {
                        temp.as_ref().is_some_and(|temp| temp.exists(table))
                    }
                    DropTarget::Table(table) => self
                        .schema_provider(context, &table.schema)?
                        .table(table.bare())
                        .await
                        .map_err(|error| PgWireError::ApiError(Box::new(error)))?
                        .is_some(),
                };
                if !exists {
                    return Err(user_error(
                        UNDEFINED_TABLE,
                        format!("table \"{}\" does not exist", target.name()),
                    ));
                }
            }
        }
        for target in &targets {
            if let DropTarget::Table(table) = target
                && self
                    .schema_provider(context, &table.schema)?
                    .table_exist(table.bare())
            {
                crate::acl::require_table_ddl(
                    context,
                    &self.database,
                    &table.schema,
                    table.bare(),
                )?;
            }
        }
        for target in targets {
            match target {
                DropTarget::Temp(table) => {
                    let dropped =
                        temp.as_ref().and_then(|temp| temp.remove(&table)).is_some();
                    if !dropped && !if_exists {
                        return Err(user_error(
                            UNDEFINED_TABLE,
                            format!("table \"{table}\" does not exist"),
                        ));
                    }
                }
                DropTarget::Table(table) => {
                    let dropped = self
                        .schema_provider(context, &table.schema)?
                        .deregister_table(table.bare())
                        .map_err(|error| PgWireError::ApiError(Box::new(error)))?
                        .is_some();
                    if !dropped && !if_exists {
                        return Err(user_error(
                            UNDEFINED_TABLE,
                            format!("table \"{table}\" does not exist"),
                        ));
                    }
                    self.remove_table_comments(context, &table);
                }
            }
        }
        Ok(Response::Execution(Tag::new("DROP TABLE")))
    }

    /// Stage `DROP TABLE` in the open block; metadata is untouched.
    async fn drop_table_staged(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        context: &SessionContext,
        transaction: &crate::transaction::SharedTransaction,
    ) -> PgWireResult<Response> {
        struct StagedDrop {
            table: PgName,
            table_info: lakesoul_metadata_proto::entity::TableInfo,
            pending_create: bool,
        }

        let temp = crate::temp_table::temp_catalog(context);
        let mut table_targets: Vec<StagedDrop> = Vec::with_capacity(names.len());
        let mut temp_targets: Vec<String> = Vec::new();
        for name in names {
            let Some(target) = self.drop_target(name, context)? else {
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("table \"{name}\" does not exist"),
                ));
            };
            match target {
                DropTarget::Temp(table) => {
                    if !temp_targets.contains(&table) {
                        temp_targets.push(table);
                    }
                }
                DropTarget::Table(table) => {
                    if table_targets.iter().any(|target| target.table == table) {
                        continue;
                    }
                    let key = table.qualified();
                    let pending_view = transaction
                        .lock()
                        .as_ref()
                        .is_some_and(|state| state.catalog.view_info(&key).is_some());
                    if self.views(context)?.exists(&table.schema, &table.table)
                        || pending_view
                    {
                        return Err(user_error(
                            WRONG_OBJECT_TYPE,
                            format!("\"{table}\" is not a table"),
                        ));
                    }
                    let provider = self
                        .schema_provider(context, &table.schema)?
                        .table(table.bare())
                        .await
                        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
                    let Some(provider) = provider else {
                        if if_exists {
                            continue;
                        }
                        return Err(user_error(
                            UNDEFINED_TABLE,
                            format!("table \"{table}\" does not exist"),
                        ));
                    };
                    let (pending_create, alter_expected) = {
                        let block = transaction.lock();
                        match block.as_ref() {
                            Some(state) => (
                                state.ddl.creates.contains_key(&key),
                                state
                                    .ddl
                                    .alters
                                    .get(&key)
                                    .map(|alter| alter.expected.clone()),
                            ),
                            None => (false, None),
                        }
                    };
                    if !pending_create {
                        crate::acl::require_table_ddl(
                            context,
                            &self.database,
                            &table.schema,
                            table.bare(),
                        )?;
                    }
                    let provider_any: &dyn std::any::Any = provider.as_ref();
                    let Some(provider) =
                        provider_any.downcast_ref::<LakeSoulTableProvider>()
                    else {
                        return Err(feature_not_supported(format!(
                            "DROP TABLE on \"{table}\" is not supported: it is a \
                             foreign table, whose definition belongs to its \
                             remote server"
                        )));
                    };
                    let effective = provider.table_info().as_ref().clone();
                    let table_info = alter_expected.unwrap_or(effective);
                    table_targets.push(StagedDrop {
                        table,
                        table_info,
                        pending_create,
                    });
                }
            }
        }

        // Resolve temp tables before taking the block lock: a missing temp
        // table reports the PostgreSQL error unless IF EXISTS was given.
        let mut dropped_temp = Vec::with_capacity(temp_targets.len());
        for table in temp_targets {
            let Some(provider) = temp.as_ref().and_then(|temp| temp.remove(&table))
            else {
                if if_exists {
                    continue;
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("table \"{table}\" does not exist"),
                ));
            };
            dropped_temp.push(provider);
        }

        let mut block = transaction.lock();
        let Some(state) = block.as_mut() else {
            return Err(user_error(
                INTERNAL_ERROR,
                "the transaction block ended while DROP TABLE was running".to_string(),
            ));
        };
        state.temp_dropped.extend(dropped_temp);
        for target in table_targets {
            let key = target.table.qualified();
            if target.pending_create {
                state.ddl.creates.remove(&key);
                state.ddl.alters.remove(&key);
                state.ddl.discarded.insert(target.table_info.table_id);
                state.catalog.remove(&key);
                state.pending_acl.created.remove(&key);
            } else {
                state.ddl.alters.remove(&key);
                state
                    .ddl
                    .discarded
                    .insert(target.table_info.table_id.clone());
                state.ddl.comments_changed |=
                    crate::comment::table_has_comments(&target.table_info);
                state.ddl.drops.insert(key.clone(), target.table_info);
                state.catalog.hide(key.clone());
                state.pending_acl.created.remove(&key);
            }
        }
        Ok(Response::Execution(Tag::new("DROP TABLE")))
    }

    /// Validate `ALTER TABLE` against the stored definition and publish the
    /// new one if it is still the definition that was validated.
    ///
    /// The catalog listing only holds table names, which `ALTER` does not
    /// change, and every lookup builds its provider from metadata, so the
    /// next statement sees the new definition without a listing refresh.
    async fn alter_table(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        let applied = self.apply_alter(alter, context, client).await;
        crate::alter::record_outcome(applied.as_ref().copied());
        applied.map(|_| Response::Execution(Tag::new("ALTER TABLE")))
    }

    /// `COMMENT ON TABLE` / `COMMENT ON COLUMN`.
    async fn comment(
        &self,
        object_type: &CommentObject,
        object_name: &ObjectName,
        comment: Option<&str>,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        match object_type {
            CommentObject::Table => {
                self.comment_table(object_name, comment, context, transaction)
                    .await
            }
            CommentObject::Column => {
                self.comment_column(object_name, comment, context, transaction)
                    .await
            }
            CommentObject::Schema => {
                self.comment_schema(object_name, comment, context, transaction)
                    .await
            }
            other => Err(feature_not_supported(format!(
                "COMMENT ON {other} is not supported"
            ))),
        }
    }

    async fn comment_table(
        &self,
        object_name: &ObjectName,
        comment: Option<&str>,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        let table = self.target(object_name, context)?;
        if self.views(context)?.exists(&table.schema, &table.table) {
            return Err(user_error(
                WRONG_OBJECT_TYPE,
                format!("\"{table}\" is a view, not a table"),
            ));
        }
        let provider = self
            .schema_provider(context, &table.schema)?
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                )
            })?;
        let provider_any: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider_any.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "COMMENT ON TABLE \"{table}\" is not supported: it is a foreign \
                 table, whose comment belongs to its remote server"
            )));
        };
        let key = table.qualified();
        let (pending_create, current) = self
            .pending_table_definition(transaction, &key, provider, &table)
            .await?;
        if !pending_create {
            crate::acl::require_table_ddl(
                context,
                &self.database,
                &table.schema,
                table.bare(),
            )?;
        }
        let properties = crate::comment::with_table_comment(&current.properties, comment)
            .map_err(|error| {
                user_error(
                    INTERNAL_ERROR,
                    format!("reading table properties for \"{table}\": {error}"),
                )
            })?;
        let update = TableDefinitionUpdate {
            schema: None,
            properties: Some(properties),
            pg_schema: None,
        };
        self.apply_comment_update(
            &table,
            provider,
            current,
            update,
            context,
            transaction,
        )
        .await?;
        Ok(Response::Execution(Tag::new("COMMENT")))
    }

    async fn comment_column(
        &self,
        object_name: &ObjectName,
        comment: Option<&str>,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        let (table, column) =
            comment_column_target(context, &self.database, object_name)?;
        if self.views(context)?.exists(&table.schema, &table.table) {
            return Err(feature_not_supported(format!(
                "COMMENT ON COLUMN \"{table}.{column}\" is not supported for a \
                 view yet"
            )));
        }
        let provider = self
            .schema_provider(context, &table.schema)?
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{table}\" does not exist"),
                )
            })?;
        let provider_any: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider_any.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "COMMENT ON COLUMN \"{table}.{column}\" is not supported: it is a \
                 foreign table, whose comment belongs to its remote server"
            )));
        };
        let key = table.qualified();
        let (pending_create, current) = self
            .pending_table_definition(transaction, &key, provider, &table)
            .await?;
        if !pending_create {
            crate::acl::require_table_ddl(
                context,
                &self.database,
                &table.schema,
                table.bare(),
            )?;
        }
        let schema = lakesoul_common::ser::arrow_java::schema_from_table_info_metadata(
            &current.table_schema,
            &current.table_schema_arrow_ipc,
            &current.table_schema_arrow_ipc_json_hash,
        )
        .map_err(|error| {
            user_error(
                INTERNAL_ERROR,
                format!("reading schema of \"{table}\": {error}"),
            )
        })?;
        let schema = crate::comment::with_column_comment(&schema, &column, comment)
            .ok_or_else(|| {
                user_error(
                    UNDEFINED_COLUMN,
                    format!("column \"{column}\" of relation \"{table}\" does not exist"),
                )
            })?;
        let update = TableDefinitionUpdate {
            schema: Some(schema_to_metadata_parts(&schema)),
            properties: None,
            pg_schema: None,
        };
        self.apply_comment_update(
            &table,
            provider,
            current,
            update,
            context,
            transaction,
        )
        .await?;
        Ok(Response::Execution(Tag::new("COMMENT")))
    }

    async fn comment_schema(
        &self,
        object_name: &ObjectName,
        comment: Option<&str>,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<Response> {
        let schema = simple_object_name(object_name, "COMMENT ON SCHEMA")?;
        validate_schema_name(&schema)?;
        if schema == PUBLIC_SCHEMA {
            crate::acl::require_namespace_write(context, &self.database)?;
            let comment = comment.map(str::to_string);
            if let Some(transaction) = transaction {
                let mut block = transaction.lock();
                let Some(state) = block.as_mut() else {
                    return Err(user_error(
                        INTERNAL_ERROR,
                        "the transaction block ended while COMMENT was running"
                            .to_string(),
                    ));
                };
                state.ddl.record_public_comment(comment);
            } else {
                let updated = self
                    .client
                    .update_namespace_comment(&self.database, comment.as_deref())
                    .await
                    .map_err(|error| {
                        user_error(
                            INTERNAL_ERROR,
                            format!("updating the public schema comment: {error}"),
                        )
                    })?;
                if !updated {
                    return Err(user_error(
                        INVALID_CATALOG_NAME,
                        format!("database \"{}\" does not exist", self.database),
                    ));
                }
                if let Some(schemas) = self.schema_catalog(context) {
                    schemas.set_comment(PUBLIC_SCHEMA, comment);
                }
            }
            return Ok(Response::Execution(Tag::new("COMMENT")));
        }
        let Some(published) = self.live_schema_entry(context, &schema).await? else {
            return Err(user_error(
                INVALID_SCHEMA_NAME,
                format!("schema \"{schema}\" does not exist"),
            ));
        };
        crate::acl::require_schema_ddl(context, &self.database, &schema)?;
        let comment = comment.map(str::to_string);
        if let Some(transaction) = transaction {
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while COMMENT was running".to_string(),
                ));
            };
            state.ddl.record_schema_comment(&schema, comment, published);
        } else {
            let changes = MetadataChangeSet {
                schemas: vec![PgSchemaChange::SetComment {
                    namespace: self.database.clone(),
                    schema: schema.clone(),
                    comment: comment.clone(),
                }],
                ..Default::default()
            };
            self.client
                .commit_metadata_transaction(changes)
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!("commenting on schema \"{schema}\": {error}"),
                    )
                })?;
            if let Some(schemas) = self.schema_catalog(context) {
                if schemas.published_entry(&schema).is_some() {
                    schemas.set_comment(&schema, comment);
                } else {
                    schemas.upsert(
                        &schema,
                        SchemaEntry {
                            comment,
                            ..published
                        },
                    );
                }
            }
        }
        Ok(Response::Execution(Tag::new("COMMENT")))
    }

    async fn pending_table_definition(
        &self,
        transaction: Option<&crate::transaction::SharedTransaction>,
        key: &str,
        provider: &LakeSoulTableProvider,
        table: &PgName,
    ) -> PgWireResult<(bool, TableInfo)> {
        let (pending_create, current) = match transaction {
            Some(transaction) => {
                let block = transaction.lock();
                match block.as_ref() {
                    Some(state) => (
                        state.ddl.creates.contains_key(key),
                        state.ddl.table_info(key),
                    ),
                    None => (false, None),
                }
            }
            None => (false, None),
        };
        let current = match current {
            Some(current) => current,
            None => provider
                .primary_table_info()
                .await
                .map_err(|error| crate::alter::publish_error(table.bare(), error))?,
        };
        Ok((pending_create, current))
    }

    async fn apply_comment_update(
        &self,
        table: &PgName,
        provider: &LakeSoulTableProvider,
        current: TableInfo,
        update: TableDefinitionUpdate,
        context: &SessionContext,
        transaction: Option<&crate::transaction::SharedTransaction>,
    ) -> PgWireResult<()> {
        let final_info = crate::ddl_transaction::apply_update(&current, &update);
        if let Some(transaction) = transaction {
            let key = table.qualified();
            let options = LakeSoulProviderOptions::from_session(&context.state());
            let rebuilt = provider
                .with_pending_table_info(options, Arc::new(final_info.clone()))
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!(
                            "rebuilding table \"{table}\" after COMMENT failed: {error}"
                        ),
                    )
                })?;
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while COMMENT was running".to_string(),
                ));
            };
            state.ddl.comments_changed = true;
            if let Some(create) = state.ddl.creates.get_mut(&key) {
                create.table_info = final_info;
            } else if let Some(alter) = state.ddl.alters.get_mut(&key) {
                crate::ddl_transaction::merge_update(&mut alter.update, update);
                alter.final_info = final_info;
            } else {
                state.ddl.alters.insert(
                    key.clone(),
                    crate::ddl_transaction::PendingAlter {
                        expected: current,
                        update,
                        final_info,
                    },
                );
            }
            state.catalog.register(key, Arc::new(rebuilt));
        } else {
            self.client
                .alter_table_definition(&current, &update)
                .await
                .map_err(|error| crate::alter::publish_error(table.bare(), error))?;
            self.upsert_table_comments(context, &final_info);
        }
        Ok(())
    }

    /// Stage `ALTER TABLE` in the open block and keep the overlay provider in
    /// step with the pending definition.
    async fn alter_table_staged(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        client: &mut dyn HookClient,
        transaction: &crate::transaction::SharedTransaction,
    ) -> PgWireResult<Response> {
        let actions = crate::alter::validate_alter(alter)?;
        let Some(table) = self.lookup_target(&alter.name, context)? else {
            if alter.if_exists {
                crate::alter::notice(
                    client,
                    format!("relation \"{}\" does not exist, skipping", alter.name),
                )
                .await?;
                return Ok(Response::Execution(Tag::new("ALTER TABLE")));
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{}\" does not exist", alter.name),
            ));
        };
        let key = table.qualified();
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let Some(provider) = schema_provider
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
        else {
            if alter.if_exists {
                crate::alter::notice(
                    client,
                    format!("relation \"{table}\" does not exist, skipping"),
                )
                .await?;
                return Ok(Response::Execution(Tag::new("ALTER TABLE")));
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        };
        let (pending_create, current) = {
            let block = transaction.lock();
            match block.as_ref() {
                Some(state) => (
                    state.ddl.creates.contains_key(&key),
                    state.ddl.table_info(&key),
                ),
                None => (false, None),
            }
        };
        if !pending_create {
            crate::acl::require_table_ddl(
                context,
                &self.database,
                &table.schema,
                table.bare(),
            )?;
        }
        let provider_any: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider_any.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "ALTER TABLE on \"{table}\" is not supported: it is a foreign \
                 table, whose definition belongs to its remote server"
            )));
        };
        let current = match current {
            Some(current) => current,
            None => provider
                .primary_table_info()
                .await
                .map_err(|error| crate::alter::publish_error(table.bare(), error))?,
        };
        if !pending_create
            && let Some(subscription) =
                crate::alter::subscription_of(&self.client, &current.table_id).await?
        {
            return Err(feature_not_supported(format!(
                "ALTER TABLE on \"{table}\" is not supported while subscription \
                 \"{subscription}\" writes it: the subscription evolves the table \
                 from its source schema"
            )));
        }
        let (update, notices) =
            crate::alter::plan_alter(table.bare(), &current, &actions)?;
        let applied = !update.is_empty();
        if applied {
            let final_info = crate::ddl_transaction::apply_update(&current, &update);
            let options = LakeSoulProviderOptions::from_session(&context.state());
            let rebuilt = provider
                .with_pending_table_info(options, Arc::new(final_info.clone()))
                .await
                .map_err(|error| {
                    user_error(
                        INTERNAL_ERROR,
                        format!(
                            "rebuilding table \"{table}\" after ALTER failed: {error}"
                        ),
                    )
                })?;
            let mut block = transaction.lock();
            let Some(state) = block.as_mut() else {
                return Err(user_error(
                    INTERNAL_ERROR,
                    "the transaction block ended while ALTER TABLE was running"
                        .to_string(),
                ));
            };
            state.ddl.comments_changed |= crate::comment::update_has_comments(&update);
            if let Some(create) = state.ddl.creates.get_mut(&key) {
                create.table_info = final_info;
            } else if let Some(alter) = state.ddl.alters.get_mut(&key) {
                crate::ddl_transaction::merge_update(&mut alter.update, update);
                alter.final_info = final_info;
            } else {
                state.ddl.alters.insert(
                    key.clone(),
                    crate::ddl_transaction::PendingAlter {
                        expected: current,
                        update,
                        final_info,
                    },
                );
            }
            state.catalog.register(key, Arc::new(rebuilt));
        }
        for message in notices {
            crate::alter::notice(client, message).await?;
        }
        crate::alter::record_outcome(Ok(applied));
        Ok(Response::Execution(Tag::new("ALTER TABLE")))
    }

    /// Run `alter`; `Ok(true)` when a new definition was published, `Ok(false)`
    /// when the statement changed nothing (`IF EXISTS` on an absent table,
    /// only no-op actions).
    async fn apply_alter(
        &self,
        alter: &AlterTable,
        context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<bool> {
        let actions = crate::alter::validate_alter(alter)?;
        let Some(table) = self.lookup_target(&alter.name, context)? else {
            if alter.if_exists {
                crate::alter::notice(
                    client,
                    format!("relation \"{}\" does not exist, skipping", alter.name),
                )
                .await?;
                return Ok(false);
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{}\" does not exist", alter.name),
            ));
        };
        let schema_provider = self.schema_provider(context, &table.schema)?;
        let Some(provider) = schema_provider
            .table(table.bare())
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?
        else {
            if alter.if_exists {
                crate::alter::notice(
                    client,
                    format!("relation \"{table}\" does not exist, skipping"),
                )
                .await?;
                return Ok(false);
            }
            return Err(user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table}\" does not exist"),
            ));
        };
        let provider: &dyn std::any::Any = provider.as_ref();
        let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            return Err(feature_not_supported(format!(
                "ALTER TABLE on \"{table}\" is not supported: it is a foreign table, \
                 whose definition belongs to its remote server"
            )));
        };
        crate::acl::require_table_ddl(
            context,
            &self.database,
            &table.schema,
            table.bare(),
        )?;
        // The definition the change is validated against, read from the
        // primary: the publication below requires the stored row to still be
        // exactly this one.
        let table_info = provider
            .primary_table_info()
            .await
            .map_err(|error| crate::alter::publish_error(table.bare(), error))?;
        if let Some(subscription) =
            crate::alter::subscription_of(&self.client, &table_info.table_id).await?
        {
            return Err(feature_not_supported(format!(
                "ALTER TABLE on \"{table}\" is not supported while subscription \
                 \"{subscription}\" writes it: the subscription evolves the table \
                 from its source schema"
            )));
        }
        let (update, notices) =
            crate::alter::plan_alter(table.bare(), &table_info, &actions)?;
        let applied = !update.is_empty();
        if applied {
            self.client
                .alter_table_definition(&table_info, &update)
                .await
                .map_err(|error| crate::alter::publish_error(table.bare(), error))?;
            let final_info = crate::ddl_transaction::apply_update(&table_info, &update);
            self.upsert_table_comments(context, &final_info);
        }
        for message in notices {
            crate::alter::notice(client, message).await?;
        }
        Ok(applied)
    }
}

impl QueryHook for DdlStatementHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move { self.handle(statement, session_context, client).await })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            // `Describe` has no columns to report for DDL; the statement is
            // claimed so that DataFusion's own DDL planner never sees it. The
            // parts analyzable from the AST alone are refused here, at Parse, the
            // way PostgreSQL reports them before Bind.
            ddl_verb(statement)?;
            let validated = self.validate(statement, session_context);
            if let (Statement::AlterTable(_), Err(error)) = (statement, &validated) {
                // Refused at Parse: the statement never reaches execution, where
                // every other outcome is counted.
                crate::alter::record_outcome(Err(error));
            }
            Some(validated.map(|()| SessionSettingsHook::placeholder_plan()))
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a datafusion::common::ParamValues,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move { self.handle(statement, session_context, client).await })
    }
}

impl DdlStatementHook {
    /// Everything a `CREATE TABLE` can be refused for without touching
    /// metadata. Used at Parse and again before the write, so a `Describe`
    /// never reports a table that could not be created.
    fn validate(
        &self,
        statement: &Statement,
        session_context: &SessionContext,
    ) -> PgWireResult<()> {
        if matches!(statement, Statement::CreateDatabase { .. }) {
            database_options(statement)?;
            return Ok(());
        }
        if let Statement::AlterSchema(alter) = statement {
            if alter.if_exists {
                return Err(feature_not_supported(
                    "ALTER SCHEMA IF EXISTS is not supported by PostgreSQL".to_string(),
                ));
            }
            let schema = simple_object_name(&alter.name, "ALTER SCHEMA")?;
            validate_schema_name(&schema)?;
            if schema == PUBLIC_SCHEMA {
                return Err(feature_not_supported(
                    "cannot alter the public schema".to_string(),
                ));
            }
            let [operation] = alter.operations.as_slice() else {
                return Err(feature_not_supported(
                    "ALTER SCHEMA accepts one RENAME or OWNER TO operation".to_string(),
                ));
            };
            match operation {
                AlterSchemaOperation::Rename { name } => {
                    let new_schema = simple_object_name(name, "ALTER SCHEMA RENAME")?;
                    validate_schema_name(&new_schema)?;
                }
                AlterSchemaOperation::OwnerTo { .. } => {}
                other => {
                    return Err(feature_not_supported(format!(
                        "ALTER SCHEMA operation {other} is not supported"
                    )));
                }
            }
            return Ok(());
        }
        if let Statement::Comment {
            object_type,
            object_name,
            ..
        } = statement
        {
            match object_type {
                CommentObject::Schema => {
                    let schema = simple_object_name(object_name, "COMMENT ON SCHEMA")?;
                    validate_schema_name(&schema)?;
                    return Ok(());
                }
                CommentObject::Table => {
                    let table = self.target(object_name, session_context)?;
                    self.schema_provider(session_context, &table.schema)?;
                    return Ok(());
                }
                CommentObject::Column => {
                    let (table, _) = comment_column_target(
                        session_context,
                        &self.database,
                        object_name,
                    )?;
                    self.schema_provider(session_context, &table.schema)?;
                    return Ok(());
                }
                CommentObject::View => {
                    return Err(feature_not_supported(
                        "COMMENT ON VIEW is not supported: pg.views has no comment \
                         column yet"
                            .to_string(),
                    ));
                }
                other => {
                    return Err(feature_not_supported(format!(
                        "COMMENT ON {other} is not supported"
                    )));
                }
            }
        }
        if let Statement::CreateSchema {
            schema_name,
            with,
            options,
            default_collate_spec,
            clone,
            ..
        } = statement
        {
            schema_target(schema_name, &self.effective_user(session_context))?;
            if with.is_some()
                || options.as_ref().is_some_and(|options| !options.is_empty())
                || default_collate_spec.is_some()
                || clone.is_some()
            {
                return Err(feature_not_supported(
                    "CREATE SCHEMA WITH/OPTIONS collation or clone clauses \
                     are not supported"
                        .to_string(),
                ));
            }
            return Ok(());
        }
        if let Statement::Drop {
            object_type: ObjectType::Schema,
            names,
            cascade,
            ..
        } = statement
        {
            let _ = cascade;
            for name in names {
                let parts = name_parts(name)?;
                let [schema] = parts.as_slice() else {
                    return Err(feature_not_supported(
                        "DROP SCHEMA accepts one schema name".to_string(),
                    ));
                };
                validate_schema_name(schema)?;
            }
            return Ok(());
        }
        if let Statement::AlterTable(alter) = statement {
            let Some(table) = self.lookup_target(&alter.name, session_context)? else {
                if alter.if_exists {
                    return Ok(());
                }
                return Err(user_error(
                    UNDEFINED_TABLE,
                    format!("relation \"{}\" does not exist", alter.name),
                ));
            };
            if let Some(new_schema) = move_to_schema_option(alter)? {
                validate_schema_name(&new_schema)?;
                self.schema_provider(session_context, &table.schema)?;
                self.schema_provider(session_context, &new_schema)?;
                return Ok(());
            }
            if let [AlterTableOperation::OwnerTo { new_owner }] =
                alter.operations.as_slice()
            {
                self.schema_provider(session_context, &table.schema)?;
                if let Owner::Ident(ident) = new_owner {
                    owner_ident(ident)?;
                }
                return Ok(());
            }
            if matches!(
                alter.operations.as_slice(),
                [AlterTableOperation::RenameTable { .. }]
            ) {
                self.schema_provider(session_context, &table.schema)?;
                return Ok(());
            }
            crate::alter::validate_alter(alter)?;
            self.schema_provider(session_context, &table.schema)?;
            return Ok(());
        }
        if let Statement::CreateView(create) = statement {
            Self::reject_unsupported_view(create)?;
            let table = self.create_target(&create.name, session_context)?;
            self.schema_provider(session_context, &table.schema)?;
            return Ok(());
        }
        if let Statement::AlterView {
            name,
            columns,
            query,
            with_options,
        } = statement
        {
            let create = Self::alter_view_as_create(
                name.clone(),
                columns,
                query.clone(),
                with_options,
            )?;
            Self::reject_unsupported_view(&create)?;
            let table = self.target(&create.name, session_context)?;
            self.schema_provider(session_context, &table.schema)?;
            return Ok(());
        }
        if let Statement::Drop {
            object_type: ObjectType::View,
            if_exists,
            names,
            ..
        } = statement
        {
            for name in names {
                if self.lookup_target(name, session_context)?.is_none() && !if_exists {
                    return Err(user_error(
                        UNDEFINED_TABLE,
                        format!("view \"{name}\" does not exist"),
                    ));
                }
            }
            return Ok(());
        }
        let Statement::CreateTable(create) = statement else {
            return Ok(());
        };
        if create.temporary {
            reject_unsupported_temp_create(create)?;
            // Temporary tables live in `pg_temp`, irrespective of the
            // connection's search path.
            let parts = name_parts(&create.name)?;
            let table = match parts.as_slice() {
                [table] => table,
                [schema, table] if schema == crate::temp_table::TEMP_SCHEMA => table,
                [schema, _] => {
                    return Err(feature_not_supported(format!(
                        "temporary tables live in pg_temp, not schema \"{schema}\""
                    )));
                }
                _ => {
                    return Err(feature_not_supported(
                        "cross-database temporary tables are not supported".to_string(),
                    ));
                }
            };
            validate_relation_name(table)?;
            return Ok(());
        }
        if create.query.is_some() {
            reject_unsupported_ctas(create)?;
            let table = self.create_target(&create.name, session_context)?;
            self.schema_provider(session_context, &table.schema)?;
            if self.warehouse.is_none() {
                return Err(feature_not_supported(
                    "CREATE TABLE AS needs a configured warehouse: start the server \
                     with --warehouse-prefix so table data has a location"
                        .to_string(),
                ));
            }
            return Ok(());
        }
        reject_unsupported_create(create)?;
        let table = self.create_target(&create.name, session_context)?;
        self.ensure_no_view(&table, session_context)?;
        let (schema, primary_key) = build_schema(&create.columns, &create.constraints)?;
        let primary_keys = primary_key_names(&schema, primary_key.as_deref());
        partition_columns(&create.hive_distribution, &schema)?;
        let mut options = table_options(&create.table_options)?;
        crate::index_ddl::normalize_and_validate_index_options(
            table.bare(),
            &mut options,
            &schema,
            &primary_keys,
        )?;
        check_create_options(table.bare(), &options)?;
        if self.warehouse.is_none() {
            return Err(feature_not_supported(
                "CREATE TABLE needs a configured warehouse: start the server \
                 with --warehouse-prefix so table data has a location"
                    .to_string(),
            ));
        }
        // The catalog is checked here too: a missing database or schema is a
        // Parse-time error in PostgreSQL.
        self.schema_provider(session_context, &table.schema)?;
        Ok(())
    }

    async fn handle(
        &self,
        statement: &Statement,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        // A DDL statement inside a block stages its metadata; outside one it
        // keeps publishing immediately.
        let block = client
            .session_extensions()
            .get::<ConnectionSession>()
            .filter(|session| {
                client.transaction_status() != TransactionStatus::Idle
                    && session.transaction.lock().is_some()
            })
            .map(|session| Arc::clone(&session.transaction));
        // DROP/ALTER resolve a name that another engine may have created after
        // this session's last ACL refresh; refresh first so the ACL view and
        // the catalog agree on whether it exists and who may change it.
        if matches!(
            statement,
            Statement::Drop {
                object_type: ObjectType::Table,
                ..
            } | Statement::AlterTable(_)
        ) && let Some(session) = client
            .session_extensions()
            .get::<crate::server::ConnectionSession>()
            && let Err(error) = session.session.refresh_acl_now().await
        {
            return Some(Err(user_error(
                "XX000",
                format!("refreshing table ACLs before DDL failed: {error}"),
            )));
        }
        let result = match statement {
            Statement::CreateDatabase { .. } => {
                match reject_in_transaction(
                    client.transaction_status(),
                    "CREATE DATABASE",
                ) {
                    Ok(()) => self.create_database(statement, session_context).await,
                    Err(error) => Err(error),
                }
            }
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                with,
                options,
                default_collate_spec,
                clone,
                ..
            } if with.is_some()
                || options.as_ref().is_some_and(|options| !options.is_empty())
                || default_collate_spec.is_some()
                || clone.is_some() =>
            {
                Err(feature_not_supported(
                    "CREATE SCHEMA WITH/OPTIONS collation or clone clauses \
                     are not supported"
                        .to_string(),
                ))
            }
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                ..
            } => {
                self.create_schema(
                    *if_not_exists,
                    schema_name,
                    session_context,
                    block.as_ref(),
                )
                .await
            }
            Statement::AlterSchema(alter) => {
                self.alter_schema(alter, session_context, block.as_ref())
                    .await
            }
            Statement::Comment {
                object_type,
                object_name,
                comment,
                ..
            } => {
                self.comment(
                    object_type,
                    object_name,
                    comment.as_deref(),
                    session_context,
                    block.as_ref(),
                )
                .await
            }
            Statement::Drop {
                object_type: ObjectType::Schema,
                if_exists,
                names,
                cascade,
                ..
            } => {
                self.drop_schema(
                    *if_exists,
                    names,
                    *cascade,
                    session_context,
                    block.as_ref(),
                )
                .await
            }
            Statement::CreateView(create) => {
                self.create_view(create, session_context, block.as_ref())
                    .await
            }
            Statement::AlterView {
                name,
                columns,
                query,
                with_options,
            } => match Self::alter_view_as_create(
                name.clone(),
                columns,
                query.clone(),
                with_options,
            ) {
                Ok(create) => match self
                    .create_view(&create, session_context, block.as_ref())
                    .await
                {
                    Ok(Response::Execution(_)) => {
                        Ok(Response::Execution(Tag::new("ALTER VIEW")))
                    }
                    Ok(other) => Ok(other),
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            },
            Statement::Drop {
                object_type: ObjectType::View,
                if_exists,
                names,
                ..
            } => {
                self.drop_view(*if_exists, names, session_context, block.as_ref())
                    .await
            }
            Statement::CreateTable(create) if create.temporary => {
                self.create_temp_table(create, session_context, block.as_ref())
                    .await
            }
            Statement::CreateTable(create) if create.query.is_some() => match &block {
                Some(transaction) => {
                    self.create_table_as_staged(
                        create,
                        session_context,
                        transaction,
                        client.transaction_status(),
                    )
                    .await
                }
                None => {
                    self.create_table_as(
                        create,
                        session_context,
                        client.transaction_status(),
                    )
                    .await
                }
            },
            Statement::CreateTable(create) => match &block {
                Some(transaction) => {
                    self.create_table_staged(create, session_context, transaction)
                        .await
                }
                None => self.create_table(create, session_context).await,
            },
            Statement::Drop {
                object_type: ObjectType::Table,
                if_exists,
                names,
                ..
            } => match &block {
                Some(transaction) => {
                    self.drop_table_staged(
                        *if_exists,
                        names,
                        session_context,
                        transaction,
                    )
                    .await
                }
                None => self.drop_table(*if_exists, names, session_context).await,
            },
            Statement::AlterTable(alter) => {
                match self
                    .move_relation_to_schema(
                        alter,
                        session_context,
                        block.as_ref(),
                        client,
                    )
                    .await
                {
                    Ok(Some(response)) => Ok(response),
                    Ok(None) => match self
                        .change_owner(alter, session_context, block.as_ref())
                        .await
                    {
                        Ok(Some(response)) => Ok(response),
                        Ok(None) => match self
                            .rename_view(alter, session_context, block.as_ref())
                            .await
                        {
                            Ok(Some(response)) => Ok(response),
                            Ok(None) => match &block {
                                Some(transaction) => {
                                    self.alter_table_staged(
                                        alter,
                                        session_context,
                                        client,
                                        transaction,
                                    )
                                    .await
                                }
                                None => {
                                    self.alter_table(alter, session_context, client).await
                                }
                            },
                            Err(error) => Err(error),
                        },
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            }
            _ => return None,
        };
        // A successful CREATE/DROP/ALTER changes the catalog objects the
        // connection's prepared statements bound at Parse: advance the
        // settings generation once for the whole statement, so their next
        // `Execute` replans against the new catalog. A refused statement has
        // not touched the catalog and must leave every plan valid.
        if block.is_none()
            && result.is_ok()
            && let Some(session) = client
                .session_extensions()
                .get::<crate::server::ConnectionSession>()
            && let Err(error) = session.session.refresh_acl_now().await
        {
            // The DDL already committed; do not turn a cache refresh failure
            // into a failed statement. The next lookup falls back to the live
            // single-table ACL check.
            tracing::warn!("refreshing table ACLs after DDL failed: {error}");
        }
        if result.is_ok()
            && let Ok(settings) = settings_generation(client)
        {
            settings.bump();
        }
        Some(result)
    }
}

/// Whether the statement is DDL handled by the simple-query batch guard.
/// Used by the simple-query batch guard; `CREATE INDEX` is answered by
/// [`crate::index_ddl::IndexStatementHook`], not this hook.
pub(crate) fn is_ddl(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::CreateDatabase { .. }
            | Statement::CreateSchema { .. }
            | Statement::CreateTable(_)
            | Statement::CreateIndex(_)
            | Statement::CreateView(_)
            | Statement::AlterView { .. }
            | Statement::AlterTable(_)
            | Statement::Drop {
                object_type: ObjectType::Table
                    | ObjectType::View
                    | ObjectType::Schema
                    | ObjectType::Index,
                ..
            }
    )
}

/// Verb of a statement this hook answers. `DROP` of anything but a table is
/// left to the read-only guard, which refuses it before execution.
fn ddl_verb(statement: &Statement) -> Option<&'static str> {
    match statement {
        Statement::CreateDatabase { .. } => Some("CREATE DATABASE"),
        Statement::CreateSchema { .. } => Some("CREATE SCHEMA"),
        Statement::CreateTable(_) => Some("CREATE TABLE"),
        Statement::CreateView(_) => Some("CREATE VIEW"),
        Statement::AlterView { .. } => Some("ALTER VIEW"),
        Statement::Drop {
            object_type: ObjectType::Table,
            ..
        } => Some("DROP TABLE"),
        Statement::Drop {
            object_type: ObjectType::View,
            ..
        } => Some("DROP VIEW"),
        Statement::Drop {
            object_type: ObjectType::Schema,
            ..
        } => Some("DROP SCHEMA"),
        Statement::AlterTable(_) => Some("ALTER TABLE"),
        Statement::AlterSchema(_) => Some("ALTER SCHEMA"),
        Statement::Comment {
            object_type: CommentObject::Schema,
            ..
        } => Some("COMMENT ON SCHEMA"),
        Statement::Comment {
            object_type: CommentObject::Table,
            ..
        } => Some("COMMENT ON TABLE"),
        Statement::Comment {
            object_type: CommentObject::Column,
            ..
        } => Some("COMMENT ON COLUMN"),
        Statement::Comment {
            object_type: CommentObject::View,
            ..
        } => Some("COMMENT ON VIEW"),
        _ => None,
    }
}

/// Refuse a simple-query batch that mixes DDL with other statements.
///
/// PostgreSQL runs the statements of one simple-query message in an implicit
/// transaction, so a later failing statement rolls back an earlier
/// `CREATE TABLE`. LakeSoul table metadata is committed when the statement
/// runs and cannot be rolled back, so the batch is refused before its first
/// statement instead of committing something PostgreSQL would have undone.
pub(crate) fn refuse_ddl_in_batch(statements: &[String]) -> PgWireResult<()> {
    if statements.len() < 2 {
        return Ok(());
    }
    let parser = PostgresCompatibilityParser::new();
    let mixes_ddl = statements.iter().any(|sql| {
        parser
            .parse(sql)
            .is_ok_and(|parsed| parsed.iter().any(is_ddl))
    });
    if !mixes_ddl {
        return Ok(());
    }
    Err(feature_not_supported(
        "LakeSoul DDL cannot be combined with other statements in one \
         simple-query message: implicit transaction support for multi-statement \
         batches is not available yet; send the statements separately"
            .to_string(),
    ))
}

/// Refuse a metadata path that is not staged by the transaction block.
///
/// Table DDL, insert, update, delete and copy all stage their metadata; this
/// helper remains for paths with external side effects or independent
/// metadata transactions (users, grants, indexes, subscriptions, truncate).
pub(crate) fn reject_in_transaction(
    transaction_status: TransactionStatus,
    verb: &str,
) -> PgWireResult<()> {
    if transaction_status == TransactionStatus::Idle {
        return Ok(());
    }
    Err(feature_not_supported(format!(
        "{verb} is not supported inside a transaction block: LakeSoul \
         metadata is committed immediately and cannot be rolled back"
    )))
}

/// PostgreSQL folds an unquoted owner name and preserves a quoted one. Unlike
/// table names, directory user names are not restricted to the identifier
/// charset, so this does not go through `normalize_ident`.
fn owner_ident(ident: &Ident) -> PgWireResult<String> {
    let value = if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    };
    if value.is_empty() || value.contains('\0') {
        return Err(user_error(SYNTAX_ERROR, "invalid owner name"));
    }
    Ok(value)
}

fn database_options(statement: &Statement) -> PgWireResult<(String, bool)> {
    let Statement::CreateDatabase {
        db_name,
        if_not_exists,
        location: None,
        managed_location: None,
        or_replace: false,
        transient: false,
        clone: None,
        data_retention_time_in_days: None,
        max_data_extension_time_in_days: None,
        external_volume: None,
        catalog: None,
        replace_invalid_characters: None,
        default_ddl_collation: None,
        storage_serialization_policy: None,
        comment: None,
        default_charset: None,
        default_collation: None,
        catalog_sync: None,
        catalog_sync_namespace_mode: None,
        catalog_sync_namespace_flatten_delimiter: None,
        with_tags: None,
        with_contacts: None,
    } = statement
    else {
        return Err(feature_not_supported(
            "CREATE DATABASE only supports a database name and IF NOT EXISTS".to_string(),
        ));
    };
    let mut parts = name_parts(db_name)?;
    if parts.len() != 1 {
        return Err(user_error(SYNTAX_ERROR, "expected a single database name"));
    }
    Ok((parts.remove(0), *if_not_exists))
}

/// Split a parsed object name into normalized parts.
///
/// Unquoted identifiers are folded to lower case the way PostgreSQL folds
/// them, so `PUBLIC.T` addresses `public.t`; a quoted name that folding would
/// change is refused because LakeSoul stores lower-case names (the provider
/// folds the schema and the table name itself, which would silently rename a
/// quoted mixed-case table).
pub(crate) fn name_parts(name: &ObjectName) -> PgWireResult<Vec<String>> {
    name.0
        .iter()
        .map(|part| match part {
            datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(ident) => {
                normalize_ident(ident)
            }
            other => Err(feature_not_supported(format!(
                "object name part {other} is not supported"
            ))),
        })
        .collect()
}

/// Fold and validate one identifier.
pub(crate) fn normalize_ident(ident: &Ident) -> PgWireResult<String> {
    let folded = ident.value.to_ascii_lowercase();
    if ident.quote_style.is_some() && ident.value != folded {
        return Err(feature_not_supported(format!(
            "quoted identifier \"{}\" is not supported: LakeSoul stores table \
             and column names in lower case, so it would be renamed to \
             \"{folded}\"; declare it unquoted or in lower case",
            ident.value
        )));
    }
    validate_name(&folded)?;
    Ok(folded)
}

/// Column names follow [`normalize_ident`] except for the LakeSoul CDC change
/// column: `rowKinds` is a reserved, case-sensitive column name that Spark and
/// Flink tables already carry, so a quoted `"rowKinds"` declares that exact
/// spelling instead of being rejected as a mixed-case identifier.
pub(crate) fn normalize_column_ident(ident: &Ident) -> PgWireResult<String> {
    if ident.quote_style.is_some() && ident.value == DEFAULT_CDC_CHANGE_COLUMN {
        validate_name(DEFAULT_CDC_CHANGE_COLUMN)?;
        return Ok(DEFAULT_CDC_CHANGE_COLUMN.to_string());
    }
    normalize_ident(ident)
}

/// Reject names LakeSoul cannot store.
///
/// A table name becomes a path segment under the database's warehouse
/// directory and a column name becomes part of the partition description
/// (`"<range>;<hash>"`, comma-separated), so separators and URL metacharacters
/// would change what those strings mean.
fn validate_name(name: &str) -> PgWireResult<()> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(feature_not_supported(format!(
            "name \"{name}\" is not supported"
        )));
    }
    let Some(bad) = name.chars().find(|c| {
        matches!(c, '/' | '\\' | '?' | '#' | '%' | ',' | ';') || c.is_control()
    }) else {
        return Ok(());
    };
    Err(feature_not_supported(format!(
        "name \"{name}\" contains \"{bad}\", which LakeSoul cannot represent: \
         table names become data paths and column names become the partition \
         description"
    )))
}

/// Refuse the `CREATE TABLE` clauses whose PostgreSQL behaviour LakeSoul
/// cannot honour, before touching metadata.
fn reject_unsupported_create(create: &CreateTable) -> PgWireResult<()> {
    reject_unsupported_create_shape(create, false, false)
}

/// Resolve and consume CTAS's `WITH (primary_key = 'column')` extension.
///
/// A CTAS cannot declare a table constraint, so the LakeSoul extension names
/// the key column as an option instead. The column is marked non-nullable the
/// way `PRIMARY KEY` marks a declared column, and the option is removed before
/// the remaining options reach the provider as table properties.
fn ctas_primary_key(
    schema: Schema,
    options: &mut HashMap<String, String>,
) -> PgWireResult<(Schema, Option<Vec<usize>>)> {
    let Some(value) = options.remove("primary_key") else {
        return Ok((schema, None));
    };
    let name = value.trim().to_ascii_lowercase();
    if name.is_empty() || name.contains(',') {
        return Err(feature_not_supported(
            "table option \"primary_key\" accepts exactly one column name".to_string(),
        ));
    }
    validate_name(&name)?;
    let index = schema.index_of(&name).map_err(|_| {
        user_error(
            UNDEFINED_COLUMN,
            format!("column \"{name}\" named in primary_key does not exist"),
        )
    })?;
    if matches!(
        schema.field(index).data_type(),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
    ) {
        return Err(feature_not_supported(format!(
            "column \"{name}\" cannot be a primary key: array columns are not \
             supported as LakeSoul keys"
        )));
    }
    let mut fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields[index] = fields[index].clone().with_nullable(false);
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok((schema, Some(vec![index])))
}

/// Refuse `CREATE TABLE AS` clauses that are outside the supported CTAS
/// subset. `CREATE TABLE AS` itself is accepted; constraints, partitioning
/// and the other table-only clauses are not.
fn reject_unsupported_ctas(create: &CreateTable) -> PgWireResult<()> {
    reject_unsupported_create_shape(create, true, false)?;
    if !create.constraints.is_empty() {
        return Err(feature_not_supported(
            "CREATE TABLE AS does not accept table constraints".to_string(),
        ));
    }
    if !matches!(create.hive_distribution, HiveDistributionStyle::NONE) {
        return Err(feature_not_supported(
            "CREATE TABLE AS does not accept PARTITIONED BY".to_string(),
        ));
    }
    if !create.columns.is_empty() {
        for column in &create.columns {
            if !column.options.is_empty() {
                return Err(feature_not_supported(format!(
                    "column options on CTAS column \"{}\" are not supported",
                    column.name
                )));
            }
        }
    }
    Ok(())
}

/// Refuse temporary-table clauses that are not part of the CTAS/temp subset.
fn reject_unsupported_temp_create(create: &CreateTable) -> PgWireResult<()> {
    reject_unsupported_create_shape(create, true, true)?;
    if !create.constraints.is_empty() {
        return Err(feature_not_supported(
            "temporary tables do not accept constraints".to_string(),
        ));
    }
    if !matches!(create.hive_distribution, HiveDistributionStyle::NONE) {
        return Err(feature_not_supported(
            "temporary tables do not accept PARTITIONED BY".to_string(),
        ));
    }
    if !matches!(create.table_options, CreateTableOptions::None) {
        return Err(feature_not_supported(
            "temporary tables do not accept WITH options".to_string(),
        ));
    }
    Ok(())
}

fn reject_unsupported_create_shape(
    create: &CreateTable,
    allow_query: bool,
    allow_temporary: bool,
) -> PgWireResult<()> {
    if create.query.is_some() && !allow_query {
        return Err(feature_not_supported(
            "CREATE TABLE AS is not supported: create the table first, then \
             insert rows"
                .to_string(),
        ));
    }
    for (flag, clause) in [
        (create.or_replace, "CREATE OR REPLACE TABLE"),
        (
            create.temporary && !allow_temporary,
            "CREATE TEMPORARY TABLE",
        ),
        (create.external, "CREATE EXTERNAL TABLE"),
        (create.like.is_some(), "CREATE TABLE ... LIKE"),
        (create.clone.is_some(), "CREATE TABLE ... CLONE"),
        (create.dynamic, "CREATE DYNAMIC TABLE"),
        (create.global.is_some(), "CREATE GLOBAL TABLE"),
        (create.transient, "CREATE TRANSIENT TABLE"),
        (create.volatile, "CREATE VOLATILE TABLE"),
        (create.iceberg, "CREATE ICEBERG TABLE"),
        (create.snapshot, "CREATE SNAPSHOT TABLE"),
        (create.without_rowid, "CREATE TABLE ... WITHOUT ROWID"),
        (create.strict, "CREATE TABLE ... STRICT"),
        (create.inherits.is_some(), "CREATE TABLE ... INHERITS"),
        (
            create.partition_by.is_some(),
            "CREATE TABLE ... PARTITION BY",
        ),
        (
            create.partition_of.is_some(),
            "CREATE TABLE ... PARTITION OF",
        ),
        (create.for_values.is_some(), "CREATE TABLE ... FOR VALUES"),
        (create.on_commit.is_some(), "CREATE TABLE ... ON COMMIT"),
        (create.on_cluster.is_some(), "CREATE TABLE ... ON CLUSTER"),
        (
            create.primary_key.is_some(),
            "CREATE TABLE ... PRIMARY KEY (clause)",
        ),
        (create.order_by.is_some(), "CREATE TABLE ... ORDER BY"),
        (create.cluster_by.is_some(), "CREATE TABLE ... CLUSTER BY"),
        (
            create.clustered_by.is_some(),
            "CREATE TABLE ... CLUSTERED BY",
        ),
        (create.version.is_some(), "CREATE TABLE ... VERSION"),
        (create.hive_formats.is_some(), "CREATE TABLE ... ROW FORMAT"),
        (create.copy_grants, "CREATE TABLE ... COPY GRANTS"),
    ] {
        if flag {
            return Err(feature_not_supported(format!("{clause} is not supported")));
        }
    }
    if create.file_format.is_some() || create.location.is_some() {
        return Err(feature_not_supported(
            "CREATE TABLE with STORED AS/LOCATION is not supported: use \
             WITH (file_format = '...')"
                .to_string(),
        ));
    }
    Ok(())
}

fn comment_def_text(comment: &CommentDef) -> &str {
    match comment {
        CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => comment,
    }
}

/// LakeSoul's `PARTITIONED BY` references existing columns; unlike Hive, it
/// does not declare additional typed columns or column constraints.
fn partition_columns(
    distribution: &HiveDistributionStyle,
    schema: &Schema,
) -> PgWireResult<Vec<String>> {
    let columns = match distribution {
        HiveDistributionStyle::NONE => return Ok(Vec::new()),
        HiveDistributionStyle::PARTITIONED { columns } => columns,
        _ => {
            return Err(feature_not_supported(
                "only PARTITIONED BY (column, ...) is supported".to_string(),
            ));
        }
    };
    let mut names = Vec::with_capacity(columns.len());
    for column in columns {
        if column.data_type != SqlDataType::Unspecified || !column.options.is_empty() {
            return Err(feature_not_supported(
                "PARTITIONED BY accepts existing column names only, without \
                 types, expressions or column options"
                    .to_string(),
            ));
        }
        let name = normalize_column_ident(&column.name)?;
        let index = schema.index_of(&name).map_err(|_| {
            user_error(
                UNDEFINED_COLUMN,
                format!("column \"{name}\" named in PARTITIONED BY does not exist"),
            )
        })?;
        if matches!(
            schema.field(index).data_type(),
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
        ) {
            return Err(feature_not_supported(format!(
                "column \"{name}\" cannot be a partition column: array columns are \
                 not supported as LakeSoul partitions"
            )));
        }
        if names.contains(&name) {
            return Err(user_error(
                DUPLICATE_COLUMN,
                format!("column \"{name}\" specified more than once in PARTITIONED BY"),
            ));
        }
        names.push(name);
    }
    Ok(names)
}

/// PG columns → Arrow schema, plus the primary-key column indices.
///
/// Names are folded the way the provider stores them (lower case), duplicate
/// columns and repeated key columns are rejected, and conflicting
/// `NULL`/`NOT NULL` declarations are refused instead of letting the last one
/// win: the metadata written here outlives the statement.
pub(crate) fn build_schema(
    columns: &[ColumnDef],
    constraints: &[TableConstraint],
) -> PgWireResult<(Schema, Option<Vec<usize>>)> {
    if columns.is_empty() {
        return Err(feature_not_supported(
            "CREATE TABLE without a column list is not supported".to_string(),
        ));
    }
    let mut fields = Vec::with_capacity(columns.len());
    let mut names: Vec<String> = Vec::with_capacity(columns.len());
    let mut declared_not_null: Vec<Option<bool>> = Vec::with_capacity(columns.len());
    let mut primary_key: Option<Vec<usize>> = None;
    for (index, column) in columns.iter().enumerate() {
        let name = normalize_column_ident(&column.name)?;
        // The rule `ALTER TABLE ... ADD COLUMN` applies: names that only
        // differ in case (in any script) are one column to Spark.
        if let Some(existing) = names
            .iter()
            .find(|existing| column_names_collide(existing, &name))
        {
            return Err(user_error(
                DUPLICATE_COLUMN,
                if *existing == name {
                    format!("column \"{name}\" specified more than once")
                } else {
                    format!(
                        "column \"{name}\" collides with column \"{existing}\": \
                         case-insensitive engines would read them as one column"
                    )
                },
            ));
        }
        let mut not_null: Option<bool> = None;
        let mut comment: Option<String> = None;
        for option in &column.options {
            match &option.option {
                ColumnOption::Comment(value) => {
                    comment = Some(value.clone());
                }
                ColumnOption::NotNull => {
                    if not_null == Some(false) {
                        return Err(conflicting_null_declaration(&name));
                    }
                    not_null = Some(true);
                }
                ColumnOption::Null => {
                    if not_null == Some(true) {
                        return Err(conflicting_null_declaration(&name));
                    }
                    not_null = Some(false);
                }
                ColumnOption::PrimaryKey(constraint) => {
                    reject_key_characteristics(
                        &name,
                        constraint.characteristics.as_ref(),
                        constraint.index_name.as_ref(),
                        constraint.index_type.as_ref(),
                        &constraint.index_options,
                    )?;
                    if primary_key.is_some() {
                        return Err(feature_not_supported(
                            "more than one primary key is not supported".to_string(),
                        ));
                    }
                    if not_null == Some(false) {
                        return Err(conflicting_null_declaration(&name));
                    }
                    not_null = Some(true);
                    primary_key = Some(vec![index]);
                }
                other => {
                    return Err(feature_not_supported(format!(
                        "column option {other} on \"{name}\" is not supported"
                    )));
                }
            }
        }
        names.push(name.clone());
        declared_not_null.push(not_null);
        let mut field =
            crate::pg_types::field_for_sql_type(&name, &column.data_type, true)?;
        if let Some(comment) = comment {
            let mut metadata = field.metadata().clone();
            metadata.insert(crate::comment::SPARK_COMMENT_KEY.to_string(), comment);
            field = field.with_metadata(metadata);
        }
        fields.push(field);
    }

    for constraint in constraints {
        match constraint {
            TableConstraint::PrimaryKey(primary) => {
                reject_key_characteristics(
                    "primary key",
                    primary.characteristics.as_ref(),
                    primary.index_name.as_ref(),
                    primary.index_type.as_ref(),
                    &primary.index_options,
                )?;
                if primary_key.is_some() {
                    return Err(feature_not_supported(
                        "more than one primary key is not supported".to_string(),
                    ));
                }
                let mut indices = Vec::with_capacity(primary.columns.len());
                for column in &primary.columns {
                    let index = primary_key_index(column, &names)?;
                    if indices.contains(&index) {
                        return Err(user_error(
                            INVALID_TABLE_DEFINITION,
                            format!(
                                "column \"{}\" appears twice in primary key constraint",
                                names[index]
                            ),
                        ));
                    }
                    indices.push(index);
                }
                primary_key = Some(indices);
            }
            other => {
                return Err(feature_not_supported(format!(
                    "table constraint {other} is not supported: LakeSoul \
                     tables have a primary key only"
                )));
            }
        }
    }

    // Primary-key columns are non-nullable; an explicit `NULL` on one of them
    // is a contradiction PostgreSQL refuses.
    if let Some(indices) = &primary_key {
        for index in indices {
            if declared_not_null[*index] == Some(false) {
                return Err(conflicting_null_declaration(&names[*index]));
            }
            if matches!(
                fields[*index].data_type(),
                DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(_, _)
            ) {
                return Err(feature_not_supported(format!(
                    "column \"{}\" cannot be a primary key: array columns are \
                     not supported as LakeSoul keys",
                    names[*index]
                )));
            }
            let field = &fields[*index];
            fields[*index] = field.as_ref().clone().with_nullable(false);
        }
    }
    // Every other declared `NOT NULL` is a stored constraint: the writer
    // enforces it (SQLSTATE 23502) and every read reports the same
    // nullability, so it must not be dropped while building the schema.
    for (index, not_null) in declared_not_null.iter().enumerate() {
        if *not_null == Some(true) && fields[index].is_nullable() {
            let field = &fields[index];
            fields[index] = field.as_ref().clone().with_nullable(false);
        }
    }
    Ok((Schema::new(fields), primary_key))
}

/// Resolve the primary-key indices of a freshly built schema to names.
pub(crate) fn primary_key_names(
    schema: &Schema,
    primary_key: Option<&[usize]>,
) -> Vec<String> {
    primary_key
        .unwrap_or_default()
        .iter()
        .map(|index| schema.field(*index).name().clone())
        .collect()
}

/// One primary-key column: a bare identifier naming an existing column.
fn primary_key_index(column: &IndexColumn, names: &[String]) -> PgWireResult<usize> {
    let Expr::Identifier(ident) = &column.column.expr else {
        return Err(feature_not_supported(
            "primary-key expressions are not supported".to_string(),
        ));
    };
    if column.column.options.sort.is_some()
        || column.column.options.nulls_first.is_some()
        || column.column.with_fill.is_some()
        || column.operator_class.is_some()
    {
        return Err(feature_not_supported(format!(
            "ordering and operator classes in the primary key are not \
             supported (column {})",
            ident.value
        )));
    }
    let name = normalize_column_ident(ident)?;
    names
        .iter()
        .position(|candidate| candidate == &name)
        .ok_or_else(|| {
            user_error(
                UNDEFINED_COLUMN,
                format!("column \"{name}\" named in key does not exist"),
            )
        })
}

/// Refuse primary-key clauses LakeSoul cannot honour instead of dropping them.
fn reject_key_characteristics(
    description: &str,
    characteristics: Option<&ConstraintCharacteristics>,
    index_name: Option<&Ident>,
    index_type: Option<&IndexType>,
    index_options: &[IndexOption],
) -> PgWireResult<()> {
    if characteristics.is_some() {
        return Err(feature_not_supported(format!(
            "constraint characteristics (DEFERRABLE/INITIALLY ...) on \
             {description} are not supported"
        )));
    }
    if index_name.is_some() || index_type.is_some() || !index_options.is_empty() {
        return Err(feature_not_supported(format!(
            "index options (USING/INCLUDE/WITH ...) on {description} are not \
             supported"
        )));
    }
    Ok(())
}

fn conflicting_null_declaration(name: &str) -> PgWireError {
    user_error(
        SYNTAX_ERROR,
        format!("conflicting NULL/NOT NULL declarations for column \"{name}\""),
    )
}

/// The Postgres JSON kind declared by a SQL type: `json`, `jsonb`, or `None`.
///
/// Both kinds are stored as UTF-8 JSON text; the marker survives in the table
/// schema and tells the wire layer which OID to report.
pub(crate) fn pg_json_kind(data_type: &SqlDataType) -> Option<&'static str> {
    match data_type {
        SqlDataType::JSON => Some("json"),
        SqlDataType::JSONB => Some("jsonb"),
        SqlDataType::Custom(name, args) if args.is_empty() => {
            let last = name.0.last()?;
            let datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(ident) = last
            else {
                return None;
            };
            match ident.value.to_ascii_lowercase().as_str() {
                "json" => Some("json"),
                "jsonb" => Some("jsonb"),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Attach the canonical Arrow JSON extension and the Postgres `json`/`jsonb`
/// marker to a field, keeping every other metadata entry.
pub(crate) fn with_json_metadata(field: Field, kind: &str) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(
        "ARROW:extension:name".to_string(),
        ARROW_JSON_EXTENSION_NAME.to_string(),
    );
    metadata.insert(PG_JSON_KEY.to_string(), kind.to_string());
    field.with_metadata(metadata)
}

/// The JSON kind stored on an Arrow field, if it carries both the canonical
/// JSON extension and the Postgres marker.
pub(crate) fn field_json_kind(field: &Field) -> Option<&'static str> {
    if field.extension_type_name() != Some(ARROW_JSON_EXTENSION_NAME) {
        return None;
    }
    match field.metadata().get(PG_JSON_KEY).map(String::as_str) {
        Some("json") => Some("json"),
        Some("jsonb") => Some("jsonb"),
        _ => None,
    }
}

/// The Arrow type of a pgvector `vector` / `vector(n)` column.
///
/// `vector(n)` is a fixed-dimension vector (`FixedSizeList(Float32, n)`); a
/// bare `vector` is variable length (`List(Float32)`). Both carry the
/// `pg.vector` marker on the field, so the wire layer reports the pgvector
/// type and clients decode values as vectors.
pub(crate) fn vector_arrow_type(
    data_type: &SqlDataType,
) -> Option<PgWireResult<DataType>> {
    if !is_vector_type(data_type) {
        return None;
    }
    let SqlDataType::Custom(_, modifiers) = data_type else {
        return Some(Err(feature_not_supported(
            "vector type must be written as vector or vector(n)".to_string(),
        )));
    };
    let element = Field::new_list_field(DataType::Float32, true);
    Some(match modifiers.as_slice() {
        [] => Ok(DataType::List(Arc::new(element))),
        [dimension] => {
            let dimension: i32 = match dimension.trim().parse() {
                Ok(dimension) => dimension,
                Err(_) => {
                    return Some(Err(user_error(
                        INVALID_PARAMETER_VALUE,
                        format!(
                            "vector dimension \"{dimension}\" is not a valid \
                             positive integer"
                        ),
                    )));
                }
            };
            if dimension <= 0 || dimension > 65_535 {
                return Some(Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "vector dimension {dimension} is out of range \
                         (expects 1..=65535)"
                    ),
                )));
            }
            Ok(DataType::FixedSizeList(Arc::new(element), dimension))
        }
        _ => Err(feature_not_supported(
            "vector accepts at most one dimension, e.g. vector(8)".to_string(),
        )),
    })
}

/// Attach the `pg.vector` marker so the column is reported as a pgvector
/// `vector` on the wire, keeping every other metadata entry.
pub(crate) fn with_vector_metadata(field: Field) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(PG_VECTOR_KEY.to_string(), "vector".to_string());
    field.with_metadata(metadata)
}

/// True when the SQL type is a pgvector `vector` / `vector(n)` type.
pub(crate) fn is_vector_column(data_type: &SqlDataType) -> bool {
    is_vector_type(data_type)
}

/// PG column type → Arrow type. The mapping is deliberately small: an
/// unsupported type is refused with `0A000` instead of being coerced into a
/// different storage type.
pub(crate) fn arrow_type_legacy(data_type: &SqlDataType) -> PgWireResult<DataType> {
    if pg_json_kind(data_type).is_some() {
        return Ok(DataType::Utf8);
    }
    if let Some(vector) = vector_arrow_type(data_type) {
        return vector;
    }
    let ty = match data_type {
        SqlDataType::SmallInt(_) | SqlDataType::Int2(_) => DataType::Int16,
        SqlDataType::Int(_) | SqlDataType::Integer(_) | SqlDataType::Int4(_) => {
            DataType::Int32
        }
        SqlDataType::BigInt(_) | SqlDataType::Int8(_) => DataType::Int64,
        SqlDataType::Real | SqlDataType::Float4 => DataType::Float32,
        SqlDataType::Double(_) | SqlDataType::DoublePrecision | SqlDataType::Float8 => {
            DataType::Float64
        }
        SqlDataType::Float(info) => match info {
            ExactNumberInfo::None => DataType::Float64,
            ExactNumberInfo::Precision(precision) if (1..=24).contains(precision) => {
                DataType::Float32
            }
            ExactNumberInfo::Precision(precision) if (25..=53).contains(precision) => {
                DataType::Float64
            }
            ExactNumberInfo::Precision(_) => {
                return Err(invalid_type(data_type, "precision must be within 1..=53"));
            }
            ExactNumberInfo::PrecisionAndScale(..) => {
                return Err(invalid_type(data_type, "FLOAT takes a precision only"));
            }
        },
        SqlDataType::Boolean | SqlDataType::Bool => DataType::Boolean,
        SqlDataType::Text
        | SqlDataType::String(_)
        | SqlDataType::Varchar(_)
        | SqlDataType::Char(_)
        | SqlDataType::Character(_)
        | SqlDataType::CharacterVarying(_) => DataType::Utf8,
        SqlDataType::Date => DataType::Date32,
        SqlDataType::Timestamp(precision, time_zone) => {
            // Arrow stores microseconds; a declared precision would have to be
            // enforced by a later write path, so only the default (6) is
            // accepted instead of accepting a modifier nothing honours.
            if let Some(precision) = precision
                && *precision != 6
            {
                return Err(feature_not_supported(format!(
                    "TIMESTAMP({precision}) is not supported: LakeSoul stores \
                     microsecond timestamps"
                )));
            }
            DataType::Timestamp(
                TimeUnit::Microsecond,
                match time_zone {
                    TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => None,
                    // `TIMESTAMPTZ` (and the standard spelling) is an instant;
                    // it is stored in UTC.
                    TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => {
                        Some(Arc::<str>::from("UTC"))
                    }
                },
            )
        }
        SqlDataType::Bytea => DataType::Binary,
        SqlDataType::Decimal(info)
        | SqlDataType::Numeric(info)
        | SqlDataType::Dec(info) => {
            let (precision, scale) = match info {
                ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                    (*precision, *scale)
                }
                ExactNumberInfo::Precision(precision) => (*precision, 0),
                ExactNumberInfo::None => {
                    return Err(invalid_type(
                        data_type,
                        "an explicit precision and scale are required",
                    ));
                }
            };
            if precision == 0 || precision > 38 {
                return Err(invalid_type(data_type, "precision must be within 1..=38"));
            }
            if scale < 0 || scale > precision as i64 {
                return Err(invalid_type(
                    data_type,
                    "scale must be within 0..=precision",
                ));
            }
            DataType::Decimal128(precision as u8, scale as i8)
        }
        _ => {
            return Err(invalid_type(
                data_type,
                "unsupported in a LakeSoul table column",
            ));
        }
    };
    Ok(ty)
}

pub(crate) fn arrow_type(data_type: &SqlDataType) -> PgWireResult<DataType> {
    crate::pg_types::arrow_type(data_type)
}

pub(crate) fn invalid_type(data_type: &SqlDataType, detail: &str) -> PgWireError {
    feature_not_supported(format!(
        "column type {data_type} is not supported: {detail}"
    ))
}

/// Refuse `WITH (...)` options no writer of the new table would apply, by
/// the rule `ALTER TABLE ... SET` uses ([`crate::alter::check_option_takes_effect`]).
/// The Vortex block options need a vector index column; index declarations
/// themselves are validated separately by
/// [`crate::index_ddl::normalize_and_validate_index_options`].
fn check_create_options(
    table: &str,
    options: &HashMap<String, String>,
) -> PgWireResult<()> {
    let mut names: Vec<&String> = options.keys().collect();
    names.sort();
    for name in names {
        if name == CREATOR_OPTION || name == DOMAIN_OPTION {
            return Err(feature_not_supported(format!(
                "table option \"{name}\" is set from the connection identity, not SQL"
            )));
        }
        if name == "vector_index_maintenance"
            && !options.contains_key("vector_index_columns")
        {
            return Err(feature_not_supported(format!(
                "table \"{table}\" requires vector_index_columns to enable vector maintenance"
            )));
        }
        if name == "primary_key" {
            return Err(feature_not_supported(
                "table option \"primary_key\" is only supported by \
                 CREATE TABLE AS; declare PRIMARY KEY on a CREATE TABLE"
                    .to_string(),
            ));
        }
        crate::alter::check_option_takes_effect(table, name, |key| {
            options.get(key).map(String::as_str)
        })?;
    }
    Ok(())
}

/// `WITH (...)` options LakeSoul understands.
fn table_options(options: &CreateTableOptions) -> PgWireResult<HashMap<String, String>> {
    let entries: &[SqlOption] = match options {
        CreateTableOptions::None => &[],
        CreateTableOptions::With(entries)
        | CreateTableOptions::Options(entries)
        | CreateTableOptions::Plain(entries) => entries,
        other => {
            return Err(feature_not_supported(format!(
                "table options {other} are not supported: use WITH (key = value)"
            )));
        }
    };
    let mut parsed = HashMap::new();
    for entry in entries {
        let (name, value) = table_option(entry)?;
        parsed.insert(name, value);
    }
    Ok(parsed)
}

/// Normalize an index-declaration property to a JSON array string.
///
/// The option is written as one SQL string, so users pass either the array
/// text (`'[{"column":"vec","dim":8}]'`) or a JSON string containing that
/// array. A single object is accepted for parity with the Python SDK.
fn normalize_index_property(name: &str, value: &str) -> PgWireResult<String> {
    let parsed: serde_json::Value = serde_json::from_str(value)
        .map_err(|error| invalid_index_property(name, &error.to_string()))?;
    let parsed = match parsed {
        serde_json::Value::String(inner) => serde_json::from_str(&inner)
            .map_err(|error| invalid_index_property(name, &error.to_string()))?,
        other => other,
    };
    let entries = match parsed {
        serde_json::Value::Array(entries) => entries,
        serde_json::Value::Object(_) => vec![parsed],
        serde_json::Value::Null => Vec::new(),
        other => {
            return Err(invalid_index_property(
                name,
                &format!("expected a JSON array or object, got {other}"),
            ));
        }
    };
    Ok(serde_json::Value::Array(entries).to_string())
}

fn invalid_index_property(name: &str, detail: &str) -> PgWireError {
    user_error(
        INVALID_PARAMETER_VALUE,
        format!("value for option \"{name}\" is not valid JSON: {detail}"),
    )
}

/// One `key = value` table option, validated and normalized. Shared by
/// `CREATE TABLE ... WITH (...)` and `ALTER TABLE ... SET (...)`.
pub(crate) fn table_option(entry: &SqlOption) -> PgWireResult<(String, String)> {
    // MySQL/Spark spell a table comment as `CREATE TABLE ... COMMENT 'text'`.
    // It is a normal `comment` property, not a writer option.
    if let SqlOption::Comment(comment) = entry {
        return Ok((
            crate::comment::TABLE_COMMENT_KEY.to_string(),
            comment_def_text(comment).to_string(),
        ));
    }
    let SqlOption::KeyValue { key, value } = entry else {
        return Err(feature_not_supported(format!(
            "table option {entry} is not supported: use key = value"
        )));
    };
    let name = key.value.to_lowercase();
    let value = literal_string(value)?;
    let value = match name.as_str() {
        "hash_bucket_num" => {
            let bucket: i64 = value.parse().map_err(|_| {
                user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"hash_bucket_num\" is not \
                             valid (expects 1..={MAX_HASH_BUCKET_NUM})"
                    ),
                )
            })?;
            if !(1..=i64::from(MAX_HASH_BUCKET_NUM)).contains(&bucket) {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value {bucket} for option \"hash_bucket_num\" is out of \
                             range (expects 1..={MAX_HASH_BUCKET_NUM})"
                    ),
                ));
            }
            bucket.to_string()
        }
        "file_format" => {
            if !matches!(value.as_str(), "parquet" | "vortex" | "vortex-compact") {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"file_format\" is not \
                             valid (expects parquet, vortex or vortex-compact)"
                    ),
                ));
            }
            value
        }
        "append_only" => {
            let normalized = value.to_ascii_lowercase();
            if !matches!(normalized.as_str(), "true" | "false") {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"append_only\" is not \
                             valid (expects true or false)"
                    ),
                ));
            }
            normalized
        }
        "use_cdc" => {
            let normalized = value.to_ascii_lowercase();
            if !matches!(normalized.as_str(), "true" | "false") {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"use_cdc\" is not \
                             valid (expects true or false)"
                    ),
                ));
            }
            normalized
        }
        "lakesoul_cdc_change_column" => {
            // Folded like a column name; the declared column is resolved
            // after `build_schema`.
            let folded = value.to_ascii_lowercase();
            validate_name(&folded)?;
            folded
        }
        "primary_key" => {
            // Only `CREATE TABLE AS` consumes this option; the value is the
            // one output column that becomes the key. Folded like a column
            // name and resolved against the query schema later.
            let folded = value.trim().to_ascii_lowercase();
            if folded.is_empty() || folded.contains(',') {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    "value for option \"primary_key\" must name exactly one column"
                        .to_string(),
                ));
            }
            validate_name(&folded)?;
            folded
        }
        "index_maintenance" => {
            let normalized = value.to_ascii_lowercase();
            if !matches!(normalized.as_str(), "inline" | "deferred") {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"index_maintenance\" is \
                         not valid (expects inline or deferred)"
                    ),
                ));
            }
            normalized
        }
        "vector_index_maintenance" => {
            if !value.eq_ignore_ascii_case("deferred") {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"vector_index_maintenance\" is \
                         not valid (expects deferred)"
                    ),
                ));
            }
            "deferred".to_string()
        }
        "vector_index_columns" | "text_index_columns" => {
            normalize_index_property(&name, &value)?
        }
        "vortex_row_block_size" => {
            let rows: usize = value.parse().map_err(|_| {
                user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \"vortex_row_block_size\" \
                             is not valid (expects a positive integer)"
                    ),
                )
            })?;
            if rows == 0 {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    "value 0 for option \"vortex_row_block_size\" is out of \
                         range (expects a positive integer)"
                        .to_string(),
                ));
            }
            rows.to_string()
        }
        "vortex_data_block_target_bytes" => {
            let bytes: u64 = value.parse().map_err(|_| {
                user_error(
                    INVALID_PARAMETER_VALUE,
                    format!(
                        "value \"{value}\" for option \
                             \"vortex_data_block_target_bytes\" is not valid \
                             (expects a positive integer)"
                    ),
                )
            })?;
            if bytes == 0 {
                return Err(user_error(
                    INVALID_PARAMETER_VALUE,
                    "value 0 for option \"vortex_data_block_target_bytes\" \
                         is out of range (expects a positive integer)"
                        .to_string(),
                ));
            }
            bytes.to_string()
        }
        other => {
            return Err(feature_not_supported(format!(
                "table option \"{other}\" is not supported (expects \
                     hash_bucket_num, file_format, append_only, use_cdc, \
                     lakesoul_cdc_change_column, primary_key, \
                     index_maintenance, vector_index_maintenance, vector_index_columns, \
                     text_index_columns, vortex_row_block_size, \
                     vortex_data_block_target_bytes)"
            )));
        }
    };
    Ok((name, value))
}

/// Default and validate the CDC change column once the schema is known.
///
/// `use_cdc = true` without an explicit change column falls back to
/// [`DEFAULT_CDC_CHANGE_COLUMN`], which must then be declared. A change column
/// must name a declared column: unlike the `CREATE EXTERNAL TABLE` path, the
/// PG front end does not inject a hidden column into the schema.
fn normalize_cdc_options(
    options: &mut HashMap<String, String>,
    schema: &Schema,
) -> PgWireResult<()> {
    let resolve = |name: &str| {
        schema
            .fields()
            .iter()
            .find(|field| field.name().eq_ignore_ascii_case(name))
            .map(|field| field.name().clone())
    };

    if let Some(name) = options.get("lakesoul_cdc_change_column").cloned() {
        let Some(field) = resolve(&name) else {
            return Err(user_error(
                UNDEFINED_COLUMN,
                format!(
                    "column \"{name}\" named by \"lakesoul_cdc_change_column\" \
                     does not exist"
                ),
            ));
        };
        options.insert("lakesoul_cdc_change_column".to_string(), field);
        return Ok(());
    }

    if options.get("use_cdc").map(String::as_str) == Some("true") {
        let Some(field) = resolve(DEFAULT_CDC_CHANGE_COLUMN) else {
            return Err(user_error(
                INVALID_PARAMETER_VALUE,
                format!(
                    "option \"use_cdc\" = true needs a change column: declare \
                     \"{DEFAULT_CDC_CHANGE_COLUMN}\" or pass \
                     \"lakesoul_cdc_change_column\""
                ),
            ));
        };
        options.insert("lakesoul_cdc_change_column".to_string(), field);
    }
    Ok(())
}

fn literal_string(value: &Expr) -> PgWireResult<String> {
    match value {
        Expr::Value(literal) => match &literal.value {
            Value::SingleQuotedString(text) | Value::Number(text, _) => Ok(text.clone()),
            Value::Boolean(flag) => Ok(flag.to_string()),
            other => Err(feature_not_supported(format!(
                "table option value {other} is not a string, number or boolean literal"
            ))),
        },
        // A negative number arrives as a unary minus over the literal; it is
        // kept as text so the option validator reports the documented range
        // error instead of a shape error.
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let Expr::Value(literal) = expr.as_ref() else {
                return Err(feature_not_supported(format!(
                    "table option value {value} is not a string or number literal"
                )));
            };
            let Value::Number(text, _) = &literal.value else {
                return Err(feature_not_supported(format!(
                    "table option value {value} is not a string or number literal"
                )));
            };
            Ok(format!("-{text}"))
        }
        other => Err(feature_not_supported(format!(
            "table option value {other} is not a string or number literal"
        ))),
    }
}

pub(crate) fn feature_not_supported(message: String) -> PgWireError {
    user_error(FEATURE_NOT_SUPPORTED, message)
}

#[cfg(test)]
mod index_type_tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn create_table(sql: &str) -> CreateTable {
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .remove(0);
        match statement {
            Statement::CreateTable(create) => create,
            other => panic!("{sql}: expected CREATE TABLE, got {other:?}"),
        }
    }

    #[test]
    fn rewrites_alter_table_set_schema() {
        for (sql, expected) in [
            (
                "ALTER TABLE marts.t SET SCHEMA archive",
                "ALTER TABLE marts.t SET (lakesoul_move_to_schema = 'archive')",
            ),
            (
                "ALTER TABLE IF EXISTS ONLY \"Marts\".\"T\" SET SCHEMA \"New\"",
                "ALTER TABLE IF EXISTS ONLY \"Marts\".\"T\" SET (lakesoul_move_to_schema = 'New')",
            ),
        ] {
            assert_eq!(
                rewrite_move_to_schema(sql).as_deref(),
                Some(expected),
                "{sql}"
            );
            let statement = Parser::parse_sql(&PostgreSqlDialect {}, expected)
                .expect("rewritten statement parses")
                .remove(0);
            let Statement::AlterTable(alter) = statement else {
                panic!("expected ALTER TABLE: {expected}");
            };
            assert!(move_to_schema_option(&alter).unwrap().is_some());
        }
        assert!(rewrite_move_to_schema("ALTER TABLE t ADD COLUMN c INT").is_none());
        assert!(rewrite_move_to_schema("ALTER TABLE t SET (a = 1)").is_none());
    }

    #[test]
    fn vector_types_map_to_arrow_lists() {
        let create = create_table("CREATE TABLE t (id BIGINT PRIMARY KEY, v vector(8))");
        let (schema, _) = build_schema(&create.columns, &create.constraints).unwrap();
        let field = schema.field_with_name("v").unwrap();
        assert!(matches!(field.data_type(), DataType::FixedSizeList(_, 8)));
        assert_eq!(
            field.metadata().get(PG_VECTOR_KEY).map(String::as_str),
            Some("vector")
        );

        let create = create_table("CREATE TABLE t (id BIGINT PRIMARY KEY, v vector)");
        let (schema, _) = build_schema(&create.columns, &create.constraints).unwrap();
        assert!(matches!(
            schema.field_with_name("v").unwrap().data_type(),
            DataType::List(_)
        ));
    }

    #[test]
    fn invalid_vector_dimensions_are_refused() {
        for sql in [
            "CREATE TABLE t (v vector(0))",
            "CREATE TABLE t (v vector(x))",
            "CREATE TABLE t (v vector(1, 2))",
        ] {
            let create = create_table(sql);
            let error = build_schema(&create.columns, &create.constraints).unwrap_err();
            assert!(
                matches!(
                    error,
                    PgWireError::UserError(ref info)
                        if info.code == INVALID_PARAMETER_VALUE
                            || info.code == FEATURE_NOT_SUPPORTED
                ),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn index_options_are_normalized() {
        use datafusion::sql::sqlparser::ast::SqlOption;
        let option = SqlOption::KeyValue {
            key: Ident::new("vector_index_columns"),
            value: Expr::Value(
                Value::SingleQuotedString(r#"[{"column":"v","dim":8}]"#.to_string())
                    .into(),
            ),
        };
        let (name, value) = table_option(&option).unwrap();
        assert_eq!(name, "vector_index_columns");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&value).unwrap(),
            serde_json::json!([{"column": "v", "dim": 8}])
        );
    }
}
