// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Rewrite the restricted `UPDATE ... FROM` shape dbt snapshots emit.
//!
//! LakeSoul's update path is a read-modify-write of the target relation: it
//! plans a `SELECT` over the target and appends the new row versions. A
//! PostgreSQL `UPDATE ... FROM` joins another relation into that plan, which
//! the planner does not express. The dbt snapshot merge only uses the join to
//! fetch one source value and to select the target rows that have a matching
//! source row, so it is rewritten before planning:
//!
//! ```sql
//! UPDATE target SET valid_to = src.valid_to
//! FROM staging AS src
//! WHERE src.scd_id = target.scd_id
//!   AND src.change_type IN ('update', 'delete')
//!   AND target.valid_to IS NULL
//! ```
//!
//! becomes
//!
//! ```sql
//! UPDATE target SET valid_to = (
//!   SELECT max(src.valid_to) FROM staging AS src
//!   WHERE src.scd_id = target.scd_id
//! )
//! WHERE EXISTS (
//!   SELECT 1 FROM staging AS src
//!   WHERE src.scd_id = target.scd_id
//!     AND src.change_type IN ('update', 'delete')
//! )
//! AND target.valid_to IS NULL
//! ```
//!
//! Only single-source, single-equality joins are accepted. Everything else
//! keeps its PostgreSQL meaning in ways the read-modify-write path cannot
//! reproduce and is refused with `0A000` instead of being silently dropped.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, ObjectName, ObjectNamePart, Query, Select,
    SelectFlavor, SelectItem, SetExpr, TableFactor, TableWithJoins, Update,
    UpdateTableFromKind, Value, ValueWithSpan, Visit, Visitor,
};
use datafusion::sql::sqlparser::tokenizer::Span;
use datafusion_postgres::pgwire::error::PgWireResult;

use crate::ddl::feature_not_supported;
use crate::pg_error::user_error;

/// One side of a conjunct, as seen by the source/target split.
const SOURCE: u8 = 1;
const TARGET: u8 = 2;

/// Which relation a column reference belongs to.
#[derive(Debug, Default)]
struct References {
    /// Bit mask of [`SOURCE`] and [`TARGET`], set for every qualified column.
    sides: u8,
    /// A column reference without a table qualifier: PostgreSQL would resolve
    /// it against the target, but this restricted rewrite refuses it so a
    /// rewrite can never silently change which relation it named.
    bare: bool,
    /// A nested subquery in the conjunction; only the dbt shape is accepted.
    subquery: bool,
    /// A qualifier that names neither the target nor the source.
    unknown: Option<String>,
}

/// Walk an expression and attribute every column reference to a relation.
struct Collector<'a> {
    target: &'a [String],
    target_alias: Option<&'a Ident>,
    source: &'a [String],
    source_alias: Option<&'a Ident>,
    references: References,
}

impl Collector<'_> {
    fn classify(&mut self, qualifier: &[String]) {
        let matches_source = self
            .source_alias
            .is_some_and(|alias| is_alias(qualifier, alias))
            || is_suffix(qualifier, self.source);
        let matches_target = self
            .target_alias
            .is_some_and(|alias| is_alias(qualifier, alias))
            || is_suffix(qualifier, self.target);
        match (matches_source, matches_target) {
            (true, false) => self.references.sides |= SOURCE,
            (false, true) => self.references.sides |= TARGET,
            // A qualifier both relations answer to is ambiguous only in
            // principle: PostgreSQL resolves it to the target. Treating it as
            // both keeps such a statement out of the restricted shape.
            (true, true) => self.references.sides |= SOURCE | TARGET,
            (false, false) => {
                if self.references.unknown.is_none() {
                    self.references.unknown = Some(qualifier.join("."));
                }
            }
        }
    }
}

impl Visitor for Collector<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::CompoundIdentifier(parts) if parts.len() > 1 => {
                let qualifier = parts[..parts.len() - 1]
                    .iter()
                    .map(|part| part.value.clone())
                    .collect::<Vec<_>>();
                self.classify(&qualifier);
            }
            Expr::Identifier(_) => self.references.bare = true,
            Expr::Subquery(_) | Expr::Exists { .. } => self.references.subquery = true,
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Collect the relation qualifiers of one expression.
fn collect(
    expr: &Expr,
    target: &[String],
    target_alias: Option<&Ident>,
    source: &[String],
    source_alias: Option<&Ident>,
) -> PgWireResult<References> {
    let mut collector = Collector {
        target,
        target_alias,
        source,
        source_alias,
        references: References::default(),
    };
    let _ = expr.visit(&mut collector);
    if let Some(qualifier) = &collector.references.unknown {
        return Err(feature_not_supported(format!(
            "UPDATE ... FROM references relation \"{qualifier}\", which is \
             neither the target nor the single FROM relation"
        )));
    }
    if collector.references.bare {
        return Err(feature_not_supported(
            "UPDATE ... FROM requires every column reference to name its \
             relation; unqualified columns are not supported"
                .to_string(),
        ));
    }
    if collector.references.subquery {
        return Err(feature_not_supported(
            "UPDATE ... FROM does not accept nested subqueries".to_string(),
        ));
    }
    Ok(collector.references)
}

/// Rewrite the statement in place; a statement without `FROM` is untouched.
pub(crate) fn rewrite(update: &mut Update) -> PgWireResult<()> {
    let Some(from) = update.from.take() else {
        return Ok(());
    };
    if update.returning.is_some() {
        return Err(feature_not_supported(
            "UPDATE ... FROM with RETURNING is not supported".to_string(),
        ));
    }
    let UpdateTableFromKind::AfterSet(mut items) = from else {
        return Err(feature_not_supported(
            "UPDATE ... FROM is only supported with the FROM clause after SET"
                .to_string(),
        ));
    };
    if items.len() != 1 {
        return Err(feature_not_supported(
            "UPDATE ... FROM supports exactly one FROM relation".to_string(),
        ));
    }
    let source = items.remove(0);
    if !source.joins.is_empty() {
        return Err(feature_not_supported(
            "UPDATE ... FROM does not support joins in the FROM clause".to_string(),
        ));
    }
    let (source_name, source_alias) = match &source.relation {
        TableFactor::Table { name, alias, .. } => (name, alias.as_ref()),
        _ => {
            return Err(feature_not_supported(
                "UPDATE ... FROM supports a plain table in the FROM clause \
                 only"
                    .to_string(),
            ));
        }
    };
    if source_alias.is_some_and(|alias| !alias.columns.is_empty()) {
        return Err(feature_not_supported(
            "UPDATE ... FROM does not support an alias column list".to_string(),
        ));
    }
    let target_name = {
        let TableFactor::Table { name, .. } = &update.table.relation else {
            return Err(user_error(
                "0A000",
                "UPDATE of a table function or subquery is not supported".to_string(),
            ));
        };
        name.clone()
    };
    let target_alias = match &update.table.relation {
        TableFactor::Table { alias, .. } => alias.as_ref(),
        _ => None,
    };
    let target_parts = name_parts(&target_name)?;
    let source_parts = name_parts(source_name)?;
    let target_alias = target_alias.map(|alias| &alias.name);
    let source_alias = source_alias.map(|alias| &alias.name);

    let mut correlations = Vec::new();
    let mut source_filters = Vec::new();
    let mut outer = Vec::new();
    if let Some(selection) = update.selection.take() {
        for conjunct in split_and(selection) {
            let references = collect(
                &conjunct,
                &target_parts,
                target_alias,
                &source_parts,
                source_alias,
            )?;
            match references.sides {
                0 | TARGET => outer.push(conjunct),
                SOURCE => source_filters.push(conjunct),
                _ => {
                    let inner = strip_nested(&conjunct);
                    let Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Eq,
                        right,
                    } = inner
                    else {
                        return Err(feature_not_supported(
                            "a join condition in UPDATE ... FROM must compare \
                             one source column and one target column with ="
                                .to_string(),
                        ));
                    };
                    let left = collect(
                        left,
                        &target_parts,
                        target_alias,
                        &source_parts,
                        source_alias,
                    )?;
                    let right = collect(
                        right,
                        &target_parts,
                        target_alias,
                        &source_parts,
                        source_alias,
                    )?;
                    let ordered = (left.sides == SOURCE && right.sides == TARGET)
                        || (left.sides == TARGET && right.sides == SOURCE);
                    if !ordered {
                        return Err(feature_not_supported(
                            "a join condition in UPDATE ... FROM must compare \
                             one source column and one target column with ="
                                .to_string(),
                        ));
                    }
                    correlations.push(conjunct);
                }
            }
        }
    }
    if correlations.is_empty() {
        return Err(feature_not_supported(
            "UPDATE ... FROM requires an equality condition between the target \
             and the FROM relation"
                .to_string(),
        ));
    }

    let mut source_selection = correlations.clone();
    source_selection.extend(source_filters);

    for assignment in &mut update.assignments {
        let value = assignment.value.clone();
        let references = collect(
            &value,
            &target_parts,
            target_alias,
            &source_parts,
            source_alias,
        )?;
        if references.sides & SOURCE == 0 {
            continue;
        }
        // DataFusion only decorrelates an aggregated correlated scalar
        // subquery, and a temp staging table carries no uniqueness constraint
        // it could use instead. `max` states the shape's assumption: dbt
        // writes one staging row per `dbt_scd_id`, so the aggregate sees one
        // value.
        assignment.value = Expr::Subquery(Box::new(select_query(
            source.clone(),
            vec![SelectItem::UnnamedExpr(max_of(value))],
            and_all(source_selection.clone()),
        )));
    }

    let exists = Expr::Exists {
        subquery: Box::new(select_query(
            source,
            vec![SelectItem::UnnamedExpr(number("1"))],
            and_all(source_selection),
        )),
        negated: false,
    };
    outer.push(exists);
    update.selection = and_all(outer);
    update.from = None;
    Ok(())
}

/// `SELECT <projection> FROM <source> [WHERE ...]`, the subquery both the
/// assignment and the `EXISTS` use.
fn select_query(
    source: TableWithJoins,
    projection: Vec<SelectItem>,
    selection: Option<Expr>,
) -> Query {
    Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(Select {
            select_token: AttachedToken::empty(),
            optimizer_hints: Vec::new(),
            distinct: None,
            select_modifiers: None,
            top: None,
            top_before_distinct: false,
            projection,
            exclude: None,
            into: None,
            from: vec![source],
            lateral_views: Vec::new(),
            prewhere: None,
            selection,
            connect_by: Vec::new(),
            group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
            cluster_by: Vec::new(),
            distribute_by: Vec::new(),
            sort_by: Vec::new(),
            having: None,
            named_window: Vec::new(),
            qualify: None,
            window_before_qualify: false,
            value_table_mode: None,
            flavor: SelectFlavor::Standard,
        }))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

/// `max(<value>)`, see the assignment rewrite for why it is an aggregate.
fn max_of(value: Expr) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new("max"))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(value))],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

fn number(value: &str) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::Number(value.to_string(), false),
        span: Span::empty(),
    })
}

/// Split a conjunction into its top-level `AND` operands.
fn split_and(expr: Expr) -> Vec<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut split = split_and(*left);
            split.extend(split_and(*right));
            split
        }
        Expr::Nested(inner) => split_and(*inner),
        other => vec![other],
    }
}

fn strip_nested(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => strip_nested(inner),
        other => other,
    }
}

fn and_all(mut expressions: Vec<Expr>) -> Option<Expr> {
    let mut combined = expressions.pop()?;
    while let Some(expression) = expressions.pop() {
        combined = Expr::BinaryOp {
            left: Box::new(expression),
            op: BinaryOperator::And,
            right: Box::new(combined),
        };
    }
    Some(combined)
}

fn name_parts(name: &ObjectName) -> PgWireResult<Vec<String>> {
    name.0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.clone())
                .ok_or_else(|| {
                    feature_not_supported(format!(
                        "relation name \"{name}\" is not a plain identifier"
                    ))
                })
        })
        .collect()
}

fn is_alias(qualifier: &[String], alias: &Ident) -> bool {
    qualifier.len() == 1 && qualifier[0].eq_ignore_ascii_case(&alias.value)
}

/// A qualifier may name the relation with a prefix of its schema path, so
/// both `table` and `schema.table` refer to `catalog.schema.table`.
fn is_suffix(qualifier: &[String], name: &[String]) -> bool {
    !name.is_empty()
        && qualifier.len() <= name.len()
        && qualifier
            .iter()
            .rev()
            .zip(name.iter().rev())
            .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn parse(sql: &str) -> Update {
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        match statements.into_iter().next() {
            Some(datafusion::sql::sqlparser::ast::Statement::Update(update)) => update,
            other => panic!("{sql}: expected UPDATE, got {other:?}"),
        }
    }

    fn error(sql: &str) -> String {
        let mut update = parse(sql);
        rewrite(&mut update).unwrap_err().to_string()
    }

    const DBT: &str = "UPDATE \"db\".\"public\".\"snap\"
        SET dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to
        FROM \"snap__dbt_tmp\" AS DBT_INTERNAL_SOURCE
        WHERE DBT_INTERNAL_SOURCE.dbt_scd_id::text = \"db\".\"public\".\"snap\".dbt_scd_id::text
          AND DBT_INTERNAL_SOURCE.dbt_change_type::text IN ('update'::text, 'delete'::text)
          AND \"db\".\"public\".\"snap\".dbt_valid_to IS NULL";

    #[test]
    fn dbt_snapshot_merge_is_rewritten() {
        let mut update = parse(DBT);
        rewrite(&mut update).expect("rewrite");
        assert!(update.from.is_none());
        let sql = update.to_string();
        assert!(
            sql.contains(
                "SET dbt_valid_to = (SELECT max(DBT_INTERNAL_SOURCE.dbt_valid_to)"
            ),
            "{sql}"
        );
        assert!(
            sql.contains("dbt_valid_to IS NULL AND EXISTS (SELECT 1"),
            "the target predicate stays outside the EXISTS: {sql}"
        );
    }

    #[test]
    fn aliased_target_is_supported() {
        let mut update = parse(
            "UPDATE snap AS dst SET valid_to = src.valid_to
             FROM staging AS src
             WHERE src.scd_id = dst.scd_id",
        );
        rewrite(&mut update).expect("rewrite");
        assert!(update.to_string().contains("WHERE EXISTS"));
    }

    #[test]
    fn unsupported_shapes_are_refused() {
        for sql in [
            "UPDATE t SET a = s.a FROM s, other WHERE s.id = t.id",
            "UPDATE t SET a = s.a FROM s JOIN other ON other.id = s.id WHERE s.id = t.id",
            "UPDATE t SET a = s.a FROM s WHERE t.id = 1",
            "UPDATE t SET a = s.a FROM s WHERE s.a = t.a OR s.b = t.b",
            "UPDATE t SET a = (SELECT x FROM u) FROM s WHERE s.id = t.id",
            "UPDATE t SET a = s.a FROM s WHERE s.id = u.id",
        ] {
            let message = error(sql);
            assert!(!message.is_empty(), "{sql}");
        }
    }

    #[test]
    fn returning_with_from_is_refused() {
        let message =
            error("UPDATE t SET a = s.a FROM s WHERE s.id = t.id RETURNING t.id");
        assert!(message.contains("RETURNING"), "{message}");
    }
}
