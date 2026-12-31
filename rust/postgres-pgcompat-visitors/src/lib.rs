// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Pure SQL-AST rewrite helpers for PostgreSQL compatibility hooks.
//!
//! These helpers own the sqlparser `Visit`/`VisitMut` implementations used by
//! `postgres-lakesoul`.  They live in a separate crate so the large set of
//! generated `visit::<T>` monomorphisations is compiled here, in a small crate
//! with a stable sccache key, instead of being re-instantiated every time the
//! server crate changes.  Every public entry point is a plain synchronous
//! function whose signature never exposes a visitor type, so callers do not
//! re-monomorphise the visitor chain.
//!
//! [`OuterReferenceAggregates`] is the exception: aggregate ownership depends on
//! the columns of every enclosing query, so it rewrites the resolved logical plan.

mod outer_aggregate;

pub use outer_aggregate::OuterReferenceAggregates;

use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    CteAsMaterialized, DataType as SqlDataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident,
    LimitClause, ObjectName, Query, Select, SetExpr, Statement, TableAliasColumnDef,
    TableFactor, Value, ValueWithSpan, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

mod scalar_set_operation;

pub use scalar_set_operation::rewrite_scalar_set_operations;

/// Name the column of `generate_series(...) x` after its alias, as PostgreSQL
/// does.
///
/// PostgreSQL gives a function that returns a scalar type, used in `FROM` with
/// a table alias and no column list, one column named after the alias:
/// `SELECT x FROM generate_series(1, 3) x`. DataFusion names that column
/// `value` whatever the alias, so the query fails to bind `x`. The rewrite
/// spells the PostgreSQL meaning out as `generate_series(1, 3) AS x(x)`.
///
/// An explicit column list, `WITH ORDINALITY`, another schema's function and an
/// unaliased call are left alone; an unaliased call keeps DataFusion's `value`
/// column. (`pg_catalog.generate_series` reaches here unqualified: the
/// compatibility parser drops `pg_catalog.`.) Returns `None` when nothing changed or the SQL does not
/// parse (the planner reports the syntax error).
pub fn rewrite_scalar_function_aliases(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("generate_series") {
        return None;
    }
    let statements = datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser::new()
        .parse(sql)
        .ok()?;
    let mut visitor = ScalarFunctionAliasVisitor { changed: false };
    let mut rewritten = Vec::with_capacity(statements.len());
    for mut statement in statements {
        let _ = VisitMut::visit(&mut statement, &mut visitor);
        rewritten.push(statement.to_string());
    }
    visitor.changed.then(|| rewritten.join("; "))
}

struct ScalarFunctionAliasVisitor {
    changed: bool,
}

impl VisitorMut for ScalarFunctionAliasVisitor {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table {
            name,
            args: Some(_),
            alias: Some(alias),
            with_ordinality: false,
            ..
        } = factor
            && alias.columns.is_empty()
            && is_generate_series(name)
        {
            alias.columns.push(TableAliasColumnDef {
                name: alias.name.clone(),
                data_type: None,
            });
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

/// An unqualified `generate_series`, as the planner resolves it.
fn is_generate_series(name: &ObjectName) -> bool {
    matches!(name.0.as_slice(), [part] if part.as_ident().is_some_and(|ident| {
        if ident.quote_style.is_some() {
            ident.value == "generate_series"
        } else {
            ident.value.eq_ignore_ascii_case("generate_series")
        }
    }))
}

/// Rewrite pgjdbc/PG wire bytea literals into `decode('...', 'hex')` calls.
pub fn rewrite_bytea_literals(sql: &str) -> PgWireResult<Option<String>> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("bytea")
        || (!lower.contains("::bytea") && !lower.contains("as bytea"))
    {
        return Ok(None);
    }
    let statements = match datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser::new().parse(sql) {
        Ok(statements) => statements,
        Err(_) => return Ok(None),
    };
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(statements.len());
    for mut statement in statements {
        let mut visitor = ByteaLiteralVisitor { changed: false };
        if let ControlFlow::Break(error) = VisitMut::visit(&mut statement, &mut visitor) {
            return Err(error);
        }
        changed |= visitor.changed;
        rewritten.push(statement.to_string());
    }
    if changed {
        Ok(Some(rewritten.join("; ")))
    } else {
        Ok(None)
    }
}

struct ByteaLiteralVisitor {
    changed: bool,
}

impl VisitorMut for ByteaLiteralVisitor {
    type Break = PgWireError;

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Cast {
            expr: inner,
            data_type: SqlDataType::Bytea,
            ..
        } = expr
        else {
            return ControlFlow::Continue(());
        };
        let Some((text, escaped)) = string_literal(inner) else {
            return ControlFlow::Continue(());
        };
        let text = text.to_string();
        match decode_bytea_literal(&text, escaped) {
            Ok(bytes) => {
                *expr = bytea_decode_expr(&bytes);
                self.changed = true;
                ControlFlow::Continue(())
            }
            Err(()) => ControlFlow::Break(invalid_bytea_literal(&text)),
        }
    }
}

fn string_literal(expr: &Expr) -> Option<(&str, bool)> {
    match expr {
        Expr::Nested(inner) => string_literal(inner),
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => Some((text, false)),
            Value::EscapedStringLiteral(text) => Some((text, true)),
            _ => None,
        },
        _ => None,
    }
}

/// PostgreSQL `byteain` for a literal's text. `escaped` distinguishes an
/// `E'...'` literal, whose backslash sequences are first interpreted by the
/// string literal parser, from a standard single-quoted literal.
fn decode_bytea_literal(text: &str, escaped: bool) -> Result<Vec<u8>, ()> {
    let text = if escaped {
        unescape_sql_literal(text)
    } else {
        text.to_string()
    };
    if let Some(hex) = text.strip_prefix("\\x") {
        if !hex.len().is_multiple_of(2) {
            return Err(());
        }
        let mut bytes = Vec::with_capacity(hex.len() / 2);
        let encoded = hex.as_bytes();
        for pair in encoded.chunks(2) {
            let high = hex_digit(pair[0])?;
            let low = hex_digit(pair[1])?;
            bytes.push(high << 4 | low);
        }
        return Ok(bytes);
    }

    let mut bytes = Vec::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            let mut buffer = [0; 4];
            bytes.extend_from_slice(ch.encode_utf8(&mut buffer).as_bytes());
            continue;
        }
        match chars.next() {
            Some('\\') => bytes.push(b'\\'),
            Some(first) if first.is_digit(8) => {
                let mut value = first.to_digit(8).ok_or(())?;
                for _ in 0..2 {
                    let digit = chars.next().and_then(|ch| ch.to_digit(8)).ok_or(())?;
                    value = value * 8 + digit;
                }
                bytes.push(u8::try_from(value).map_err(|_| ())?);
            }
            _ => return Err(()),
        }
    }
    Ok(bytes)
}

fn hex_digit(byte: u8) -> Result<u8, ()> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(()),
    }
}

fn unescape_sql_literal(text: &str) -> String {
    let mut unescaped = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            unescaped.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => unescaped.push('\\'),
            Some('\'') => unescaped.push('\''),
            Some('n') => unescaped.push('\n'),
            Some('r') => unescaped.push('\r'),
            Some('t') => unescaped.push('\t'),
            Some('b') => unescaped.push('\u{8}'),
            Some('f') => unescaped.push('\u{c}'),
            Some(other) => {
                unescaped.push('\\');
                unescaped.push(other);
            }
            None => unescaped.push('\\'),
        }
    }
    unescaped
}

fn bytea_decode_expr(bytes: &[u8]) -> Expr {
    let hex = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    Expr::Function(Function {
        name: ObjectName::from(Ident::new("decode")),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString(hex).with_empty_span(),
                ))),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString("hex".to_string()).with_empty_span(),
                ))),
            ],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn invalid_bytea_literal(text: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "22P02".to_string(),
        format!("invalid input syntax for type bytea: \"{text}\""),
    )))
}

/// Rewrites pgjdbc's primary-key metadata query.
///
/// pgjdbc calls `information_schema._pg_expandarray(i.indkey)` to turn the
/// index key vector into one row per key column. That set-returning function
/// is not implemented here, so the query never reaches the catalog scan.
/// LakeSoul's catalog keeps the primary-key columns in the table provider, so
/// the hook answers pgjdbc's outer six-column projection directly from those
///
/// Whether a statement is a catalog-projection query needing rewrite.
pub fn is_catalog_projection_query(statement: &Statement) -> bool {
    is_catalog_projection_query_impl(statement)
}

/// Rewrite catalog-projection subqueries (limit/strip correlation).
pub fn rewrite_catalog_projection(statement: &Statement) -> Statement {
    rewrite_catalog_projection_impl(statement)
}

pub struct CatalogProjectionHook;

fn is_catalog_projection_query_impl(statement: &Statement) -> bool {
    if !matches!(statement, Statement::Query(_)) {
        return false;
    }
    let lower = statement.to_string().to_ascii_lowercase();
    lower.contains("pg_attribute")
        && (lower.contains("format_type") || lower.contains("json_build_object"))
}

fn rewrite_catalog_projection_impl(statement: &Statement) -> Statement {
    let mut statement = statement.clone();
    let mut visitor = CatalogProjectionVisitor;
    let _ = VisitMut::visit(&mut statement, &mut visitor);
    statement
}

struct CatalogProjectionVisitor;

impl CatalogProjectionVisitor {
    fn has_correlation(&self, query: &Query) -> bool {
        if let SetExpr::Select(select) = &*query.body {
            let table_aliases: HashSet<String> = select
                .from
                .iter()
                .flat_map(|twj| {
                    let mut aliases = HashSet::new();
                    Self::collect_table_aliases_from_table_factor(
                        &twj.relation,
                        &mut aliases,
                    );
                    for join in &twj.joins {
                        Self::collect_table_aliases_from_table_factor(
                            &join.relation,
                            &mut aliases,
                        );
                    }
                    aliases
                })
                .collect();

            let mut has_correlation = false;
            let mut visitor =
                CorrelationCheckVisitor(&mut has_correlation, &table_aliases);
            let _ = Visit::visit(query, &mut visitor);
            has_correlation
        } else {
            false
        }
    }

    fn has_limit(&self, query: &Query) -> bool {
        query.limit_clause.is_some() || query.fetch.is_some()
    }

    fn collect_table_aliases_from_table_factor(
        table_factor: &TableFactor,
        aliases: &mut HashSet<String>,
    ) {
        if let TableFactor::Table {
            alias: Some(alias), ..
        } = table_factor
        {
            aliases.insert(alias.name.value.clone());
        }
    }
}

struct CorrelationCheckVisitor<'a>(&'a mut bool, &'a HashSet<String>);

impl Visitor for CorrelationCheckVisitor<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Value(ValueWithSpan {
                value: Value::Placeholder(_),
                ..
            }) => {
                *self.0 = true;
            }
            Expr::CompoundIdentifier(idents)
                if !idents.is_empty() && !self.1.contains(&idents[0].value) =>
            {
                *self.0 = true;
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl VisitorMut for CatalogProjectionVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Subquery(subquery) = expr {
            if self.has_correlation(subquery) {
                *expr = Expr::Value(Value::Null.with_empty_span());
            } else if !self.has_limit(subquery) {
                subquery.limit_clause = Some(LimitClause::LimitOffset {
                    limit: Some(Expr::Value(
                        Value::Number("1".to_string(), false).with_empty_span(),
                    )),
                    offset: None,
                    limit_by: vec![],
                });
            }
        }
        ControlFlow::Continue(())
    }
}

/// Replace `pg_settings` table factors with the derived `(VALUES ...)` table.
pub fn rewrite_pg_settings(
    statement: &Statement,
    derived: TableFactor,
) -> Option<Statement> {
    let mut visitor = SettingsTableVisitor {
        derived,
        replaced: false,
    };
    let mut statement = statement.clone();
    let _ = VisitMut::visit(&mut statement, &mut visitor);
    visitor.replaced.then_some(statement)
}

struct SettingsTableVisitor {
    derived: TableFactor,
    replaced: bool,
}

impl VisitorMut for SettingsTableVisitor {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        factor: &mut TableFactor,
    ) -> std::ops::ControlFlow<Self::Break> {
        let TableFactor::Table { name, alias, .. } = factor else {
            return std::ops::ControlFlow::Continue(());
        };
        let Some(last) = name.0.last().and_then(|part| part.as_ident()) else {
            return std::ops::ControlFlow::Continue(());
        };
        if !last.value.eq_ignore_ascii_case("pg_settings") {
            return std::ops::ControlFlow::Continue(());
        }
        let mut derived = self.derived.clone();
        if let TableFactor::Derived {
            alias: derived_alias,
            ..
        } = &mut derived
            && let Some(alias) = alias
            && let Some(derived_alias) = derived_alias
        {
            derived_alias.name = alias.name.clone();
        }
        *factor = derived;
        self.replaced = true;
        std::ops::ControlFlow::Continue(())
    }
}

/// Materialize `WITH` CTEs that are referenced more than once.
///
/// PostgreSQL materializes a CTE by default and DataFusion inlines it unless
/// the statement says `AS MATERIALIZED`.  For a CTE with more than one
/// reference, inlining evaluates the body once per reference (for example a
/// TPC-H revenue CTE used by both the main query and a scalar subquery).
/// Marking those CTEs as `MATERIALIZED` restores single evaluation; DataFusion
/// spills the buffered result when it exceeds the memory budget.
///
/// Every `WITH` clause in the statement is considered. References are counted
/// against the innermost visible CTE with the same canonical identifier, so
/// quoted identifier case and nested name shadowing follow PostgreSQL rules.
/// Explicit `MATERIALIZED` / `NOT MATERIALIZED`, recursive `WITH`, and queries
/// that do not parse are left alone.
pub fn rewrite_multi_use_ctes(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("with") {
        return None;
    }
    let mut statements =
        datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser::new()
            .parse(sql)
            .ok()?;
    if statements.len() != 1 {
        return None;
    }
    let selected = {
        let query = match &statements[0] {
            Statement::Query(query) => query.as_ref(),
            Statement::Insert(insert) => insert.source.as_deref()?,
            _ => return None,
        };
        if query.with.as_ref().is_some_and(|with| with.recursive) {
            return None;
        }
        let mut counter = CteReferenceCounter::default();
        let _ = Visit::visit(query, &mut counter);
        let selected: HashSet<usize> = counter
            .counts
            .iter()
            .enumerate()
            .filter_map(|(id, count)| (*count > 1).then_some(id))
            .collect();
        if selected.is_empty() {
            return None;
        }
        selected
    };
    let mut changed = false;
    {
        let query = match &mut statements[0] {
            Statement::Query(query) => query.as_mut(),
            Statement::Insert(insert) => insert.source.as_deref_mut()?,
            _ => return None,
        };
        let mut materializer = CteMaterializer {
            selected: &selected,
            next_candidate: 0,
            changed: &mut changed,
        };
        let _ = VisitMut::visit(query, &mut materializer);
    }
    changed.then(|| statements[0].to_string())
}

/// PostgreSQL folds unquoted identifiers to lower case and keeps quoted
/// identifiers exact, so `"T"` and `t` are different CTE names.
fn cte_ident_name(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

struct CteScopeEntry {
    name: String,
    candidate: Option<usize>,
}

struct CteScopeFrame {
    entries: Vec<CteScopeEntry>,
    cte_query_addrs: Vec<usize>,
    recursive: bool,
    /// Set when this query is the defining body of the parent frame's CTE at
    /// this declaration position.
    cte_body_index: Option<usize>,
}

#[derive(Default)]
struct CteReferenceCounter {
    frames: Vec<CteScopeFrame>,
    counts: Vec<usize>,
}

impl CteReferenceCounter {
    fn count_reference(&mut self, name: &str) {
        let mut visible_prefix = None;
        for index in (0..self.frames.len()).rev() {
            let matched = {
                let frame = &self.frames[index];
                frame
                    .entries
                    .iter()
                    .enumerate()
                    .find_map(|(position, entry)| {
                        let visible = visible_prefix.is_none_or(|limit| position < limit);
                        (visible && entry.name == name).then_some(entry.candidate)
                    })
            };
            if let Some(candidate) = matched {
                if let Some(id) = candidate {
                    self.counts[id] += 1;
                }
                return;
            }
            if index > 0 {
                visible_prefix = self.frames[index].cte_body_index.and_then(|position| {
                    (!self.frames[index - 1].recursive).then_some(position)
                });
            }
        }
    }
}

impl Visitor for CteReferenceCounter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let cte_body_index = self.frames.last().and_then(|parent| {
            parent
                .cte_query_addrs
                .iter()
                .position(|addr| *addr == query as *const Query as usize)
        });
        let recursive = query.with.as_ref().is_some_and(|with| with.recursive);
        let mut entries = Vec::new();
        let mut cte_query_addrs = Vec::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                cte_query_addrs.push(cte.query.as_ref() as *const Query as usize);
                let candidate = if !recursive
                    && cte.materialized.is_none()
                    && cte_body_is_expensive(&cte.query)
                {
                    let id = self.counts.len();
                    self.counts.push(0);
                    Some(id)
                } else {
                    None
                };
                entries.push(CteScopeEntry {
                    name: cte_ident_name(&cte.alias.name),
                    candidate,
                });
            }
        }
        self.frames.push(CteScopeFrame {
            entries,
            cte_query_addrs,
            recursive,
            cte_body_index,
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.frames.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        if let [part] = relation.0.as_slice()
            && let Some(ident) = part.as_ident()
        {
            let name = cte_ident_name(ident);
            self.count_reference(&name);
        }
        ControlFlow::Continue(())
    }
}

struct CteMaterializer<'a> {
    selected: &'a HashSet<usize>,
    next_candidate: usize,
    changed: &'a mut bool,
}

impl VisitorMut for CteMaterializer<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let Some(with) = query.with.as_mut() else {
            return ControlFlow::Continue(());
        };
        let recursive = with.recursive;
        for cte in &mut with.cte_tables {
            if !recursive
                && cte.materialized.is_none()
                && cte_body_is_expensive(&cte.query)
            {
                let id = self.next_candidate;
                self.next_candidate += 1;
                if self.selected.contains(&id) {
                    cte.materialized = Some(CteAsMaterialized::Materialized);
                    *self.changed = true;
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether a CTE body is more expensive than a single base-table scan.
///
/// Plain scans are left inline so each reference can still prune partitions
/// and apply its own filters; marking them `MATERIALIZED` disables both.
fn cte_body_is_expensive(query: &Query) -> bool {
    let mut visitor = CteCostVisitor::default();
    let _ = Visit::visit(query, &mut visitor);
    visitor.expensive
}

#[derive(Default)]
struct CteCostVisitor {
    expensive: bool,
    relations: usize,
}

impl Visitor for CteCostVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if query.with.is_some()
            || query.order_by.is_some()
            || query.limit_clause.is_some()
            || query.fetch.is_some()
            || !query.locks.is_empty()
            || query.for_clause.is_some()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
        {
            self.expensive = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        let grouped = match &select.group_by {
            GroupByExpr::All(_) => true,
            GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
        };
        if select.distinct.is_some()
            || grouped
            || select.having.is_some()
            || select.prewhere.is_some()
            || select.top.is_some()
            || select.into.is_some()
            || select.qualify.is_some()
            || !select.named_window.is_empty()
            || !select.lateral_views.is_empty()
            || !select.connect_by.is_empty()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || select.from.len() > 1
            || select.from.iter().any(|table| !table.joins.is_empty())
        {
            self.expensive = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &TableFactor,
    ) -> ControlFlow<Self::Break> {
        match table_factor {
            TableFactor::Table { args: None, .. } => ControlFlow::Continue(()),
            _ => {
                self.expensive = true;
                ControlFlow::Break(())
            }
        }
    }

    fn pre_visit_relation(&mut self, _relation: &ObjectName) -> ControlFlow<Self::Break> {
        self.relations += 1;
        if self.relations > 1 {
            self.expensive = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if matches!(
            expr,
            Expr::Function(_)
                | Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
        ) {
            self.expensive = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// Whether a statement references the virtual `pg_cursors` relation.
pub fn references_pg_cursors(statement: &Statement) -> bool {
    references_pg_cursors_impl(statement)
}

fn references_pg_cursors_impl(statement: &Statement) -> bool {
    if !matches!(statement, Statement::Query(_)) {
        return false;
    }
    struct Detector(bool);
    impl Visitor for Detector {
        type Break = ();
        fn pre_visit_table_factor(
            &mut self,
            table_factor: &TableFactor,
        ) -> ControlFlow<Self::Break> {
            if let TableFactor::Table { name, .. } = table_factor
                && name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case("pg_cursors"))
            {
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut detector = Detector(false);
    let _ = Visit::visit(statement, &mut detector);
    detector.0
}

#[cfg(test)]
mod tests {
    use super::{rewrite_multi_use_ctes, rewrite_scalar_function_aliases};

    #[test]
    fn multi_use_ctes_are_materialized() {
        let sql = "WITH revenue AS (SELECT s_suppkey, sum(l_extendedprice) AS total FROM lineitem GROUP BY s_suppkey) \
                   SELECT s_suppkey, total FROM revenue WHERE total = (SELECT max(total) FROM revenue)";
        let rewritten = rewrite_multi_use_ctes(sql).expect("rewrite");
        assert!(
            rewritten.to_ascii_lowercase().contains("as materialized"),
            "{rewritten}"
        );
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );
    }

    #[test]
    fn quoted_and_nested_multi_use_ctes_are_materialized() {
        for sql in [
            r#"WITH "t" AS (SELECT random() AS x)
               SELECT a.x = b.x AS same FROM "t" a CROSS JOIN "t" b"#,
            r#"WITH "T" AS (SELECT random() AS x)
               SELECT a.x = b.x AS same FROM "T" a CROSS JOIN "T" b"#,
            r#"WITH "t" AS (SELECT random() AS x)
               SELECT a.x = b.x AS same FROM t a CROSS JOIN t b"#,
            r#"SELECT * FROM (
                 WITH t AS (SELECT random() AS x)
                 SELECT a.x = b.x AS same FROM t a CROSS JOIN t b
               ) s"#,
        ] {
            let rewritten = rewrite_multi_use_ctes(sql)
                .unwrap_or_else(|| panic!("no rewrite: {sql}"));
            assert_eq!(
                rewritten
                    .to_ascii_lowercase()
                    .matches("as materialized")
                    .count(),
                1,
                "{rewritten}"
            );
        }
    }

    #[test]
    fn quoted_cte_names_are_case_sensitive() {
        for sql in [
            r#"WITH "T" AS (SELECT random() AS x)
               SELECT a.x = b.x FROM t a CROSS JOIN t b"#,
            r#"WITH "T" AS (SELECT random() AS x)
               SELECT a.x = b.x FROM "t" a CROSS JOIN "t" b"#,
            r#"WITH t AS (SELECT random() AS x)
               SELECT a.x = b.x FROM "T" a CROSS JOIN "T" b"#,
        ] {
            assert_eq!(rewrite_multi_use_ctes(sql), None, "{sql}");
        }
    }

    #[test]
    fn nested_cte_shadowing_uses_the_innermost_scope() {
        // The inner CTE body sees the outer CTE, not itself; each is used once.
        let sql = r#"WITH t AS (SELECT random() AS x)
                      SELECT * FROM (
                        WITH t AS (SELECT x FROM t)
                        SELECT * FROM t
                      ) s"#;
        assert_eq!(rewrite_multi_use_ctes(sql), None);

        // Only the inner CTE is multi-use; the outer CTE has one reference.
        let sql = r#"WITH t AS (SELECT random() AS x)
                      SELECT * FROM t WHERE EXISTS (
                        SELECT 1 FROM (
                          WITH t AS (SELECT random() AS x)
                          SELECT a.x = b.x FROM t a CROSS JOIN t b
                        ) s
                      )"#;
        let rewritten = rewrite_multi_use_ctes(sql).expect("inner CTE rewrite");
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );

        // The inner CTE body resolves its own name to the outer CTE, which
        // makes the outer CTE multi-use while the inner CTE is used once.
        let sql = r#"WITH t AS (SELECT random() AS x)
                      SELECT * FROM t WHERE EXISTS (
                        SELECT 1 FROM (
                          WITH t AS (SELECT x FROM t)
                          SELECT * FROM t
                        ) s
                      )"#;
        let rewritten =
            rewrite_multi_use_ctes(sql).expect("outer CTE is referenced twice");
        assert!(
            rewritten
                .to_ascii_lowercase()
                .starts_with("with t as materialized"),
            "{rewritten}"
        );
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );

        // Only the outer CTE is multi-use; the inner single-use CTE shadows it
        // in the inner query body without being materialized itself.
        let sql = r#"WITH t AS (SELECT random() AS x)
                      SELECT a.x = b.x FROM t a CROSS JOIN t b WHERE EXISTS (
                        SELECT 1 FROM (
                          WITH t AS (SELECT 1 AS x)
                          SELECT * FROM t
                        ) s
                      )"#;
        let rewritten = rewrite_multi_use_ctes(sql).expect("outer CTE rewrite");
        assert!(
            rewritten
                .to_ascii_lowercase()
                .starts_with("with t as materialized"),
            "{rewritten}"
        );
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );
    }

    #[test]
    fn sibling_ctes_and_nested_recursive_shadowing() {
        let sql = r#"WITH a AS (SELECT random() AS x),
                           b AS (SELECT x FROM a)
                      SELECT * FROM a CROSS JOIN b"#;
        let rewritten = rewrite_multi_use_ctes(sql).expect("a is referenced twice");
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );

        let sql = r#"WITH t AS (SELECT random() AS x)
                      SELECT * FROM t a CROSS JOIN t b WHERE EXISTS (
                        WITH RECURSIVE t(n) AS (
                          SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3
                        )
                        SELECT * FROM t
                      )"#;
        let rewritten = rewrite_multi_use_ctes(sql).expect("outer t is still multi-use");
        assert_eq!(
            rewritten
                .to_ascii_lowercase()
                .matches("as materialized")
                .count(),
            1,
            "{rewritten}"
        );
    }

    #[test]
    fn plain_scan_multi_use_cte_is_left_inline() {
        let sql = "WITH t AS (SELECT part, b FROM tbl) \
                   SELECT part, b FROM t WHERE part = 0 \
                   UNION ALL SELECT part, b FROM t WHERE part = 1";
        assert_eq!(rewrite_multi_use_ctes(sql), None);
    }

    #[test]
    fn single_use_and_explicit_ctes_are_left_alone() {
        for sql in [
            "WITH once AS (SELECT 1 AS x) SELECT * FROM once",
            "WITH revenue AS NOT MATERIALIZED (SELECT 1 AS total) SELECT max(total) FROM revenue",
            "WITH revenue AS MATERIALIZED (SELECT 1 AS total) SELECT max(total) FROM revenue",
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t",
            "SELECT 1",
            "WITH broken AS (SELECT",
        ] {
            assert_eq!(rewrite_multi_use_ctes(sql), None, "{sql}");
        }
    }

    #[test]
    fn generate_series_alias_names_its_column() {
        for (sql, expected) in [
            (
                "SELECT x FROM generate_series(1, 3) x",
                "SELECT x FROM generate_series(1, 3) x (x)",
            ),
            (
                "SELECT g FROM GENERATE_SERIES(1, 3) AS g WHERE g > 1",
                "SELECT g FROM GENERATE_SERIES(1, 3) AS g (g) WHERE g > 1",
            ),
            (
                "SELECT \"X\" FROM generate_series(1, 3) \"X\"",
                "SELECT \"X\" FROM generate_series(1, 3) \"X\" (\"X\")",
            ),
            (
                "SELECT * FROM t WHERE id IN (SELECT s FROM generate_series(1, 2) s)",
                "SELECT * FROM t WHERE id IN (SELECT s FROM generate_series(1, 2) s (s))",
            ),
            // The compatibility parser drops `pg_catalog.`: the same function.
            (
                "SELECT x FROM pg_catalog.generate_series(1, 3) x",
                "SELECT x FROM generate_series(1, 3) x (x)",
            ),
        ] {
            assert_eq!(
                rewrite_scalar_function_aliases(sql).as_deref(),
                Some(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn other_forms_are_left_alone() {
        for sql in [
            "SELECT i FROM generate_series(1, 3) AS t(i)",
            "SELECT value FROM generate_series(1, 3)",
            "SELECT x FROM generate_series(1, 3) WITH ORDINALITY x",
            "SELECT x FROM \"Generate_Series\"(1, 3) x",
            "SELECT x FROM range(1, 3) x",
            "SELECT generate_series FROM t x",
            "SELECT x FROM generate_series(1, 3 x",
        ] {
            assert_eq!(rewrite_scalar_function_aliases(sql), None, "{sql}");
        }
    }
}
