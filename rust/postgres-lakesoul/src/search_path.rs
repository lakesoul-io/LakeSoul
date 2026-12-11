// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL `search_path`: session state, relation resolution and the
//! pre-planning rewrite of unqualified relation names.
//!
//! DataFusion resolves an unqualified table through a single default schema.
//! PostgreSQL searches `pg_temp`, `pg_catalog` and then each schema of the
//! search path. This module supplies that behaviour above DataFusion:
//!
//! * [`SearchPathHandle`] is the connection-local state (the path and the
//!   catalogs needed to resolve a name), stored as a session config extension;
//! * [`SearchPathResolver`] resolves one relation name against the catalogs;
//! * [`qualify_sql`] rewrites every unqualified relation in a parsed statement
//!   to the schema PostgreSQL would choose. A name no schema holds is rewritten
//!   to `pg_catalog.<name>`, which is a guaranteed miss, so it can never fall
//!   back to `public`.
//!
//! Only relation names are resolved. Type, function and operator names do not
//! follow `search_path` in this endpoint yet.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::catalog::CatalogProviderList;
use datafusion::common::Result as DFResult;
use datafusion::common::config::{ConfigExtension, ExtensionOptions};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    CopySource, Expr, Ident, ObjectName, ObjectNamePart, Query, SetExpr, Statement,
    TableFactor, TableObject, Value, VisitMut, VisitorMut,
};
use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use datafusion_postgres::pgwire::error::PgWireResult;
use parking_lot::RwLock;

use crate::catalog::{PUBLIC_SCHEMA, PgDatabaseCatalogList, SEARCH_PATH_MISS_SCHEMA};
use crate::pg_error::user_error;
use crate::pg_index::PgIndexCatalog;
use crate::session::{PgEffectiveUser, SessionSettings};
use crate::temp_table::TempTableCatalog;

const INVALID_PARAMETER_VALUE: &str = "22023";
const PG_CATALOG: &str = "pg_catalog";
const PG_TEMP: &str = "pg_temp";
const INFORMATION_SCHEMA: &str = "information_schema";
const USER_PATH_ENTRY: &str = "$user";

/// PostgreSQL's default search path in this endpoint.
///
/// PostgreSQL itself starts with `"$user", public`; this endpoint keeps
/// `public, pg_catalog` for compatibility with the existing catalog layout and
/// the values previous releases reported.
pub(crate) fn default_search_path() -> Vec<String> {
    vec![PUBLIC_SCHEMA.to_string(), PG_CATALOG.to_string()]
}

/// The connection-local state a `search_path` resolution needs.
///
/// Stored in the session config as an extension so hooks, UDFs and the query
/// path all read the same values.
#[derive(Debug, Clone)]
pub(crate) struct SearchPathHandle {
    pub(crate) settings: Arc<RwLock<SessionSettings>>,
    pub(crate) catalog: Arc<PgDatabaseCatalogList>,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) effective_user: Arc<PgEffectiveUser>,
    pub(crate) temp: Arc<TempTableCatalog>,
    pub(crate) indexes: Arc<PgIndexCatalog>,
}

impl ConfigExtension for SearchPathHandle {
    const PREFIX: &'static str = "lakesoul_pg_search_path";
}

impl ExtensionOptions for SearchPathHandle {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        // The path is connection state shared by every clone of the session
        // config, exactly like `PgEffectiveUser`.
        Box::new(self.clone())
    }

    fn set(&mut self, _key: &str, _value: &str) -> DFResult<()> {
        Ok(())
    }

    fn entries(&self) -> Vec<datafusion::common::config::ConfigEntry> {
        Vec::new()
    }
}

impl SearchPathHandle {
    pub(crate) fn resolver(&self) -> SearchPathResolver {
        SearchPathResolver {
            database: self.database.clone(),
            effective_user: self
                .effective_user
                .user
                .read()
                .clone()
                .unwrap_or_else(|| self.user.clone()),
            path: self.settings.read().search_path.clone(),
            catalog: Arc::clone(&self.catalog),
            temp: Arc::clone(&self.temp),
            indexes: Arc::clone(&self.indexes),
        }
    }
}

/// The handle of the session behind `context`, if it was installed.
pub(crate) fn handle_from_context(context: &SessionContext) -> Option<SearchPathHandle> {
    context
        .state()
        .config()
        .options()
        .extensions
        .get::<SearchPathHandle>()
        .cloned()
}

/// A resolver for one statement, with the search path snapshotted.
pub(crate) struct SearchPathResolver {
    database: String,
    effective_user: String,
    path: Vec<String>,
    catalog: Arc<PgDatabaseCatalogList>,
    temp: Arc<TempTableCatalog>,
    indexes: Arc<PgIndexCatalog>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IndexLookup {
    /// The name resolves to an index in this schema.
    Index { schema: String, name: String },
    /// The name resolves to a relation that is not an index (`42809`).
    Relation { schema: String },
    /// No relation with this name exists in the active path.
    Missing,
}

impl SearchPathResolver {
    /// Resolve an unqualified table/view name to the schema that owns it.
    ///
    /// The order is PostgreSQL's: the temporary schema unless explicitly
    /// placed, `pg_catalog` unless explicitly placed, then the path.
    pub(crate) fn resolve_relation(&self, name: &str) -> Option<String> {
        for schema in self.effective_schemas() {
            match schema.as_str() {
                PG_TEMP => {
                    if self.temp.exists(name) {
                        return Some(PG_TEMP.to_string());
                    }
                }
                INFORMATION_SCHEMA => {
                    // Information schema relations are provided by DataFusion
                    // outside the catalog provider list. They are searchable
                    // only when explicitly qualified today.
                }
                schema => {
                    if self
                        .catalog
                        .catalog(&self.database)
                        .and_then(|catalog| catalog.schema(schema))
                        .is_some_and(|provider| provider.table_exist(name))
                    {
                        return Some(schema.to_string());
                    }
                }
            }
        }
        None
    }

    /// The first existing schema of the explicit path, i.e. PostgreSQL's
    /// `current_schema()`.
    pub(crate) fn current_schema(&self) -> Option<String> {
        for raw in &self.path {
            let name = self.expand_entry(raw);
            if name.is_empty() {
                continue;
            }
            if name == PG_TEMP {
                if !self.temp.is_empty() {
                    return Some(PG_TEMP.to_string());
                }
                continue;
            }
            if self.schema_exists(&name) {
                return Some(name);
            }
        }
        None
    }

    /// Resolve an index name through the path.
    ///
    /// The lookup stops at the first schema that holds *any* relation with
    /// this name, so a table shadowing an index in a later schema reports
    /// `42809` like PostgreSQL.
    pub(crate) fn resolve_index(&self, name: &str) -> IndexLookup {
        for schema in self.effective_schemas() {
            if schema == PG_TEMP {
                continue;
            }
            if let Some(entry) = self.indexes.lookup(&schema, name) {
                return IndexLookup::Index {
                    schema,
                    name: entry.name.clone(),
                };
            }
            if self
                .catalog
                .catalog(&self.database)
                .and_then(|catalog| catalog.schema(&schema))
                .is_some_and(|provider| provider.table_exist(name))
            {
                return IndexLookup::Relation { schema };
            }
        }
        IndexLookup::Missing
    }

    /// Resolve the schema of a name written as `schema.table` or `table`.
    ///
    /// Used by table-name arguments of functions that do not go through the
    /// SQL planner (`SHOW TAGS`, index maintenance functions).
    pub(crate) fn resolve_written_name(&self, written: &str) -> Option<(String, String)> {
        let (schema, table) = written
            .rsplit_once('.')
            .map_or((None, written), |(schema, table)| {
                (Some(schema.trim_matches('"')), table.trim_matches('"'))
            });
        let table = table.to_ascii_lowercase();
        if let Some(schema) = schema {
            return Some((schema.to_ascii_lowercase(), table));
        }
        self.resolve_relation(&table).map(|schema| (schema, table))
    }

    /// The explicit path entries that exist, most significant first.
    pub(crate) fn explicit_schemas(&self) -> Vec<String> {
        let mut schemas = Vec::with_capacity(self.path.len());
        for raw in &self.path {
            let name = self.expand_entry(raw);
            if name.is_empty() {
                continue;
            }
            if name == PG_TEMP {
                if !self.temp.is_empty() {
                    schemas.push(name);
                }
            } else if self.schema_exists(&name) {
                schemas.push(name);
            }
        }
        dedupe(schemas)
    }

    /// Whether an unresolved name may fall back to DataFusion's default
    /// schema. `public` is that default, and its provider can lazily load a
    /// view created by a peer after this connection's catalog snapshot.
    pub(crate) fn public_in_path(&self) -> bool {
        self.explicit_schemas()
            .iter()
            .any(|schema| schema == PUBLIC_SCHEMA)
    }

    /// The full PostgreSQL search order, including the implicit temp and
    /// catalog schemas.
    pub(crate) fn all_schemas(&self) -> Vec<String> {
        let explicit = self.explicit_schemas();
        let mut schemas = Vec::with_capacity(explicit.len() + 2);
        if !explicit.iter().any(|schema| schema == PG_TEMP) && !self.temp.is_empty() {
            schemas.push(PG_TEMP.to_string());
        }
        if !explicit.iter().any(|schema| schema == PG_CATALOG) {
            schemas.push(PG_CATALOG.to_string());
        }
        schemas.extend(explicit);
        dedupe(schemas)
    }

    fn effective_schemas(&self) -> Vec<String> {
        self.all_schemas()
    }

    fn expand_entry(&self, raw: &str) -> String {
        let raw = raw.trim();
        if raw.eq_ignore_ascii_case(USER_PATH_ENTRY) {
            let user = self.effective_user.to_ascii_lowercase();
            if self.schema_exists(&user) {
                return user;
            }
            return String::new();
        }
        raw.to_ascii_lowercase()
    }

    fn schema_exists(&self, name: &str) -> bool {
        if name.is_empty() {
            return false;
        }
        if name == PG_CATALOG || name == INFORMATION_SCHEMA || name == PG_TEMP {
            return true;
        }
        self.catalog
            .catalog(&self.database)
            .is_some_and(|catalog| catalog.schema(name).is_some())
    }
}

/// Parse `SET search_path` values.
///
/// `Ok(None)` means `DEFAULT`; `Ok(Some(path))` is the normalized path and
/// `Err` carries PostgreSQL's `22023` for an invalid list.
pub(crate) fn parse_search_path_values(
    values: &[Expr],
) -> PgWireResult<Option<Vec<String>>> {
    let mut path = Vec::new();
    let mut saw_default = false;
    for value in values {
        match value {
            Expr::Identifier(ident) => {
                if ident.value.eq_ignore_ascii_case("default") {
                    saw_default = true;
                } else {
                    path.push(normalize_path_entry(&ident.value));
                }
            }
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(value)
                | Value::EscapedStringLiteral(value)
                | Value::UnicodeStringLiteral(value) => {
                    path.extend(parse_search_path_text(value)?);
                }
                Value::DoubleQuotedString(value) => {
                    path.push(normalize_path_entry(value));
                }
                Value::Placeholder(value) if value.eq_ignore_ascii_case("DEFAULT") => {
                    saw_default = true;
                }
                other => {
                    return Err(invalid_search_path(format!(
                        "invalid value for parameter \"search_path\": {other}"
                    )));
                }
            },
            other => {
                return Err(invalid_search_path(format!(
                    "invalid value for parameter \"search_path\": {other}"
                )));
            }
        }
    }
    if saw_default {
        if !path.is_empty() {
            return Err(invalid_search_path(
                "DEFAULT cannot be combined with schema names".to_string(),
            ));
        }
        return Ok(None);
    }
    Ok(Some(path))
}

/// Parse the textual form of a search path, as sent by `set_config`, a startup
/// parameter, or a quoted `SET search_path = '...'` value.
pub(crate) fn parse_search_path_text(input: &str) -> PgWireResult<Vec<String>> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut path = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut chars = trimmed.chars().peekable();
    while let Some(ch) = chars.next() {
        if quoted {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    quoted = false;
                }
            } else {
                current.push(ch);
            }
            continue;
        }
        match ch {
            '"' => {
                quoted = true;
            }
            ',' => {
                push_path_entry(&mut path, &mut current)?;
            }
            ch if ch.is_whitespace() => {
                // Surrounding whitespace is not part of an entry. Keep it
                // inside quotes only (handled above).
            }
            ch => {
                current.push(ch);
            }
        }
    }
    if quoted {
        return Err(invalid_search_path(
            "unterminated quoted identifier in search_path".to_string(),
        ));
    }
    push_path_entry(&mut path, &mut current)?;
    Ok(path)
}

fn push_path_entry(path: &mut Vec<String>, current: &mut String) -> PgWireResult<()> {
    let entry = current.trim();
    if entry.is_empty() {
        return Err(invalid_search_path(
            "invalid list syntax in parameter \"search_path\"".to_string(),
        ));
    }
    path.push(normalize_path_entry(entry));
    current.clear();
    Ok(())
}

fn normalize_path_entry(entry: &str) -> String {
    if entry.eq_ignore_ascii_case(USER_PATH_ENTRY) {
        USER_PATH_ENTRY.to_string()
    } else {
        entry.to_ascii_lowercase()
    }
}

/// The value `SHOW search_path` and `current_setting('search_path')` report.
pub(crate) fn format_search_path(path: &[String]) -> String {
    path.iter()
        .map(|entry| quote_path_entry(entry))
        .collect::<Vec<_>>()
        .join(", ")
}

fn quote_path_entry(entry: &str) -> String {
    if entry.eq_ignore_ascii_case(USER_PATH_ENTRY) {
        return "\"$user\"".to_string();
    }
    let safe = entry
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_lowercase() || ch == '_')
        && entry
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_');
    if safe {
        entry.to_string()
    } else {
        format!("\"{}\"", entry.replace('"', "\"\""))
    }
}

fn dedupe(mut schemas: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::with_capacity(schemas.len());
    schemas.retain(|schema| seen.insert(schema.clone()));
    schemas
}

fn invalid_search_path(
    message: String,
) -> datafusion_postgres::pgwire::error::PgWireError {
    user_error(INVALID_PARAMETER_VALUE, message)
}

/// Resolve a table name written as a string argument (`SHOW TAGS`,
/// `lakesoul_rebuild_index`) through the search path.
pub(crate) fn resolve_written_relation_with(
    handle: &SearchPathHandle,
    written: &str,
) -> String {
    handle
        .resolver()
        .resolve_written_name(written)
        .map(|(schema, table)| format!("{schema}.{table}"))
        .unwrap_or_else(|| written.to_string())
}

/// [`resolve_written_relation_with`] for a session context.
pub(crate) fn resolve_written_relation(
    context: &SessionContext,
    written: &str,
) -> String {
    handle_from_context(context)
        .map(|handle| resolve_written_relation_with(&handle, written))
        .unwrap_or_else(|| written.to_string())
}

/// Rewrite the unqualified relations of `sql` to their resolved schemas.
///
/// Returns `None` when the statement needs no change, so the caller can pass
/// the original text to the upstream parser unchanged. A parse failure is also
/// `None`: the upstream parser reports the real syntax error.
pub(crate) fn qualify_sql(
    sql: &str,
    resolver: &SearchPathResolver,
) -> PgWireResult<Option<String>> {
    let parser = PostgresCompatibilityParser::new();
    let Ok(mut statements) = parser.parse(sql) else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Ok(None);
    }
    let mut qualifier = Qualifier::new(resolver);
    let _ = statements[0].visit(&mut qualifier);
    let regclass = sql.to_ascii_lowercase().contains("::regclass");
    if !qualifier.changed && !regclass {
        return Ok(None);
    }
    let mut rendered = statements[0].to_string();
    if regclass {
        // The pinned catalog rewrites `'name'::regclass` to a lookup whose
        // one-part branch compares against `current_schema()`. PostgreSQL
        // resolves a one-part regclass name through the whole path, not only
        // its first schema. The surrounding `parse_ident(parts)` shape makes
        // this replacement unambiguous.
        if rendered.contains("parse_ident(") && rendered.contains("current_schema()") {
            let replaced = rendered.replace(
                "n.nspname = current_schema()",
                "array_contains(current_schemas(false), n.nspname)",
            );
            if replaced != rendered {
                rendered = replaced;
            } else if !qualifier.changed {
                return Ok(None);
            }
        } else if !qualifier.changed {
            return Ok(None);
        }
    }
    Ok(Some(rendered))
}

/// Qualify `sql` for the connection behind `context`.
///
/// `None` means the statement needs no change (or the session was built
/// without a search path handle, as some unit tests do).
pub(crate) fn qualify_for_context(
    context: &SessionContext,
    sql: &str,
) -> PgWireResult<Option<String>> {
    let Some(handle) = handle_from_context(context) else {
        return Ok(None);
    };
    qualify_sql(sql, &handle.resolver())
}

/// Qualify a statement in place; used by the detached-query runner, which
/// plans ASTs rather than SQL text. Returns whether anything changed.
pub(crate) fn qualify_statement(
    statement: &mut Statement,
    resolver: &SearchPathResolver,
) -> bool {
    let mut qualifier = Qualifier::new(resolver);
    let _ = statement.visit(&mut qualifier);
    qualifier.changed
}

struct Qualifier<'a> {
    resolver: &'a SearchPathResolver,
    /// One frame per enclosing query's `WITH` clause.
    cte_frames: Vec<Vec<String>>,
    changed: bool,
}

impl<'a> Qualifier<'a> {
    fn new(resolver: &'a SearchPathResolver) -> Self {
        Self {
            resolver,
            cte_frames: Vec::new(),
            changed: false,
        }
    }

    fn cte_visible(&self, name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        self.cte_frames
            .iter()
            .rev()
            .any(|frame| frame.iter().any(|cte| cte == &name))
    }

    fn qualify_name(&mut self, name: &mut ObjectName) {
        if name.0.len() != 1 {
            return;
        }
        let Some(ident) = name.0[0].as_ident() else {
            return;
        };
        let written = ident.value.to_ascii_lowercase();
        if written.is_empty() || self.cte_visible(&written) {
            return;
        }
        let Some(schema) = self.resolver.resolve_relation(&written) else {
            if self.resolver.public_in_path() {
                return;
            }
            name.0.insert(
                0,
                ObjectNamePart::Identifier(Ident::with_quote(
                    '"',
                    SEARCH_PATH_MISS_SCHEMA,
                )),
            );
            self.changed = true;
            return;
        };
        name.0.insert(
            0,
            ObjectNamePart::Identifier(Ident::with_quote('"', schema)),
        );
        self.changed = true;
    }

    /// An INSERT/COPY/TRUNCATE target is a table, never a CTE reference.
    fn qualify_target(&mut self, name: &mut ObjectName) {
        if name.0.len() != 1 {
            return;
        }
        let Some(ident) = name.0[0].as_ident() else {
            return;
        };
        let written = ident.value.to_ascii_lowercase();
        if written.is_empty() {
            return;
        }
        let Some(schema) = self.resolver.resolve_relation(&written) else {
            if self.resolver.public_in_path() {
                return;
            }
            name.0.insert(
                0,
                ObjectNamePart::Identifier(Ident::with_quote(
                    '"',
                    SEARCH_PATH_MISS_SCHEMA,
                )),
            );
            self.changed = true;
            return;
        };
        name.0.insert(
            0,
            ObjectNamePart::Identifier(Ident::with_quote('"', schema)),
        );
        self.changed = true;
    }

    fn qualify_set_expr_tables(&mut self, body: &mut SetExpr) {
        match body {
            SetExpr::Table(table) => {
                if table.schema_name.is_some() {
                    return;
                }
                let Some(name) = table.table_name.as_deref() else {
                    return;
                };
                let written = name.to_ascii_lowercase();
                if written.is_empty() {
                    return;
                }
                let Some(schema) = self.resolver.resolve_relation(&written) else {
                    if self.resolver.public_in_path() {
                        return;
                    }
                    table.schema_name = Some(SEARCH_PATH_MISS_SCHEMA.to_string());
                    self.changed = true;
                    return;
                };
                table.schema_name = Some(schema);
                self.changed = true;
            }
            SetExpr::SetOperation { left, right, .. } => {
                self.qualify_set_expr_tables(left);
                self.qualify_set_expr_tables(right);
            }
            SetExpr::Query(query) => {
                // The nested query is visited by the normal traversal, which
                // pushes its own CTE frame.
                let _ = query;
            }
            _ => {}
        }
    }
}

impl VisitorMut for Qualifier<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let frame = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| cte.alias.name.value.to_ascii_lowercase())
                    .collect()
            })
            .unwrap_or_default();
        self.cte_frames.push(frame);
        self.qualify_set_expr_tables(&mut query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.cte_frames.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table {
            name, args: None, ..
        } = table_factor
        {
            self.qualify_name(name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(
        &mut self,
        statement: &mut Statement,
    ) -> ControlFlow<Self::Break> {
        match statement {
            Statement::Insert(insert) => {
                if let TableObject::TableName(name) = &mut insert.table {
                    self.qualify_target(name);
                }
            }
            Statement::Copy {
                source: CopySource::Table { table_name, .. },
                ..
            } => {
                self.qualify_target(table_name);
            }
            Statement::Truncate(truncate) => {
                for target in &mut truncate.table_names {
                    self.qualify_target(&mut target.name);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn expr(sql: &str) -> Expr {
        Parser::new(&PostgreSqlDialect {})
            .try_with_sql(sql)
            .unwrap()
            .parse_expr()
            .unwrap()
    }

    #[test]
    fn parses_identifier_and_string_lists() {
        assert_eq!(
            parse_search_path_values(&[expr("marts"), expr("public")]).unwrap(),
            Some(vec!["marts".to_string(), "public".to_string()])
        );
        assert_eq!(
            parse_search_path_values(&[expr("'pg_catalog, public'")]).unwrap(),
            Some(vec!["pg_catalog".to_string(), "public".to_string()])
        );
        assert_eq!(
            parse_search_path_values(&[expr("'\"$user\", public'")]).unwrap(),
            Some(vec!["$user".to_string(), "public".to_string()])
        );
        assert_eq!(parse_search_path_values(&[expr("DEFAULT")]).unwrap(), None);
        assert_eq!(
            parse_search_path_values(&[expr("''")]).unwrap(),
            Some(vec![])
        );
    }

    #[test]
    fn rejects_invalid_lists() {
        assert!(parse_search_path_values(&[expr("'a,,b'")]).is_err());
        assert!(parse_search_path_values(&[expr("'a,\"b'")]).is_err());
    }

    #[test]
    fn formats_like_postgres() {
        assert_eq!(
            format_search_path(&["pg_catalog".to_string(), "public".to_string()]),
            "pg_catalog, public"
        );
        assert_eq!(
            format_search_path(&["$user".to_string(), "public".to_string()]),
            "\"$user\", public"
        );
    }
}
