// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Planning of SQL `UPDATE` on a LakeSoul table.
//!
//! The statement is planned as an `INSERT ... SELECT` with the replace write
//! operation: one scan reads the merge-on-read live rows, a projection builds
//! every column of the new row (the assignment expressions for the columns the
//! statement sets, the old column for the rest), and the existing LakeSoul
//! write/commit pair appends the new versions and publishes them against the
//! partition snapshot the scan read.
//!
//! On a CDC table the plan instead writes two versions per matched row: the
//! old key with a `delete` change marker first, then the new row with an
//! `insert` marker. Both come from one scan that evaluates `WHERE` once per
//! row and is then expanded into the pair; a hidden version column keeps that
//! order inside one key. Both versions are published in one commit under the
//! same strict version check as any `UPDATE`. `RETURNING` still reads only the new-row projection,
//! and [`PlannedUpdate::matched_rows`] turns the written-row count back into
//! the matched-row count.
//!
//! All assignment expressions are evaluated against the same scanned row, so
//! `SET a = b, b = a` swaps values, while `WHERE` runs before the projection.
//! The statement binds one primary-metadata snapshot before the scan is
//! planned: [`plan_update`] with [`SnapshotMode::Capture`] reads it from the
//! primary, installs it for every scan of the target table (including
//! self-referencing subqueries), and the returned [`PlannedUpdate`] keeps it
//! installed until it is dropped - i.e. through execution and commit.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::Field;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Column, TableReference};
use datafusion::datasource::{DefaultTableSource, TableProvider, source_as_provider};
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    Expr as DfExpr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection,
    TableSource, cast, ident, lit, when,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, CastKind, DataType as SqlDataType, Expr, GroupByExpr, Ident,
    ObjectName, Query, Select, SelectFlavor, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins, TimezoneInfo, Update, Value, ValueWithSpan,
};
use lakesoul_metadata_proto::entity::PartitionInfo;
use rootcause::compat::boxed_error::IntoBoxedError;

use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::distributed::planner::plan_contains_subquery;
use crate::pg_assignment::{self, AssignmentError};
use crate::write_mode::{
    FixedSnapshot, LakeSoulFixedSnapshot, LakeSoulSnapshotGuard, UpdateUnsupported,
};

/// SQLSTATE `undefined_column`.
pub const UNDEFINED_COLUMN: &str = "42703";
/// SQLSTATE `syntax_error` (duplicate assignment target).
pub const SYNTAX_ERROR: &str = "42601";
/// SQLSTATE `datatype_mismatch` (assignment is not castable).
pub const DATATYPE_MISMATCH: &str = "42804";
/// SQLSTATE `invalid_text_representation` (literal does not convert).
pub const INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// SQLSTATE `feature_not_supported`.
pub const FEATURE_NOT_SUPPORTED: &str = "0A000";

/// Whether planning may take a snapshot for execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    /// Analysis only (Parse of a prepared statement): the plan is built from
    /// the current catalog view for parameter typing, but no partition
    /// snapshot is pinned and nothing is installed in the session.
    PlanOnly,
    /// Execution: capture the primary partition snapshot before the scan is
    /// planned and keep it installed until the [`PlannedUpdate`] is dropped.
    Capture,
}

/// The identity a prepared `UPDATE` was analysed against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateIdentity {
    pub table_id: String,
    pub table_namespace: String,
    pub table_name: String,
}

/// A planned `UPDATE`, and (when captured) the snapshot it must execute with.
///
/// Keep this value alive until the statement has been executed: dropping it
/// removes the fixed snapshot from the session and restores the statement's
/// runtime-subquery planning state.
pub struct PlannedUpdate {
    pub plan: LogicalPlan,
    pub identity: UpdateIdentity,
    pub snapshot: Option<Arc<Vec<PartitionInfo>>>,
    /// The full-new-row projection the write consumes. `RETURNING` reads the
    /// same values so the response cannot diverge from the committed rows.
    returning_input: Option<Arc<LogicalPlan>>,
    returning_schema: Option<SchemaRef>,
    /// Row versions the write produces per matched row: 2 on a CDC table
    /// (tombstone and new row), 1 otherwise.
    versions_per_row: u64,
    _snapshot_guard: Option<LakeSoulSnapshotGuard>,
    _subquery_guard: Option<RuntimeSubqueryGuard>,
}

impl PlannedUpdate {
    /// The plan to execute.
    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    /// The `UPDATE N` count for a plan whose write reported `written` rows.
    ///
    /// The write sink counts row versions. A CDC update writes a tombstone
    /// and a new row for every matched row, both selected by the same `WHERE`
    /// on the same snapshot, so its count is exactly twice the matched rows.
    pub fn matched_rows(&self, written: u64) -> u64 {
        debug_assert_eq!(
            written % self.versions_per_row,
            0,
            "a CDC update wrote a tombstone without its new row"
        );
        written / self.versions_per_row
    }

    /// The plan and target schema a `RETURNING` projection should read.
    pub fn returning(&self) -> Option<(&LogicalPlan, &SchemaRef)> {
        Some((
            self.returning_input.as_ref()?,
            self.returning_schema.as_ref()?,
        ))
    }
}

impl fmt::Debug for PlannedUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlannedUpdate")
            .field("identity", &self.identity)
            .field("has_snapshot", &self.snapshot.is_some())
            .field("has_subquery", &self._subquery_guard.is_some())
            .finish_non_exhaustive()
    }
}

/// Keeps the statement's runtime subqueries as expressions, not as joins, for
/// as long as the planned statement lives.
///
/// The upstream distributed builder sets
/// `optimizer.enable_physical_uncorrelated_scalar_subquery = false`
/// (`with_distributed_planner` disables it because a worker stage cannot ship
/// a `ScalarSubqueryExec`). With that option off, the optimizer rewrites an
/// uncorrelated `SET n = (SELECT ...)` into `LEFT JOIN ... ON true` while this
/// statement is optimized - the very first thing `plan_update` does - and a
/// later planner can no longer see the subquery at all. LakeSoul's session
/// factory restores the option; this guard also protects contexts built
/// directly through upstream's builder. Such a join is not an
/// equivalent update: a subquery returning several rows duplicates the target
/// row instead of raising PostgreSQL's `21000`, so the statement may publish a
/// row and report a count instead of its error.
///
/// While the guard lives, the session state leaves the option enabled, so both
/// the statement's own optimization and the execution-time optimization keep
/// the subquery as an `Expr::ScalarSubquery`. The coordinator-only placement
/// gate in [`crate::distributed::planner`] then recognizes the write and plans
/// it on the coordinator, where `ScalarSubqueryExec` provides the shared
/// result and the typed cardinality error.
///
/// The setting is connection-local and a connection runs one statement at a
/// time, so restoring it on drop cannot race another statement.
pub(crate) struct RuntimeSubqueryGuard {
    state: Arc<parking_lot::RwLock<SessionState>>,
    previous: bool,
}

impl RuntimeSubqueryGuard {
    /// Enables runtime scalar subqueries for the current session state.
    pub(crate) fn install(session: &SessionContext) -> Self {
        let state = session.state_ref();
        let previous = state
            .read()
            .config()
            .options()
            .optimizer
            .enable_physical_uncorrelated_scalar_subquery;
        if !previous {
            state
                .write()
                .config_mut()
                .options_mut()
                .optimizer
                .enable_physical_uncorrelated_scalar_subquery = true;
        }
        Self { state, previous }
    }
}

impl Drop for RuntimeSubqueryGuard {
    fn drop(&mut self) {
        // Only undo this guard's own change; a session that already planned
        // with physical subqueries keeps its setting.
        if !self.previous {
            self.state
                .write()
                .config_mut()
                .options_mut()
                .optimizer
                .enable_physical_uncorrelated_scalar_subquery = false;
        }
    }
}

/// Why an `UPDATE` could not be planned.
#[derive(Debug)]
pub enum UpdatePlanError {
    /// The statement shape is outside the supported boundary.
    Unsupported(String),
    /// The table kind does not support a read-modify-write update.
    Table(UpdateUnsupported),
    /// The target table does not exist.
    TableNotFound(String),
    /// A column named by `SET` does not exist.
    UnknownColumn(String),
    /// The same column is assigned twice.
    DuplicateAssignment(String),
    /// An assignment fails PostgreSQL's assignment-cast rules.
    Assignment(AssignmentError),
    /// The table was dropped and recreated between Parse and Execute.
    IdentityChanged { table: String },
    /// The session has no per-statement snapshot handle.
    MissingSnapshotHandle,
    /// Planning itself failed.
    DataFusion(DataFusionError),
}

impl UpdatePlanError {
    /// PostgreSQL SQLSTATE for this planning failure.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Unsupported(_) | Self::Table(_) => FEATURE_NOT_SUPPORTED,
            Self::TableNotFound(_) | Self::IdentityChanged { .. } => "42P01",
            Self::UnknownColumn(_) => UNDEFINED_COLUMN,
            Self::DuplicateAssignment(_) => SYNTAX_ERROR,
            Self::Assignment(error) => error.sqlstate,
            Self::MissingSnapshotHandle | Self::DataFusion(_) => "XX000",
        }
    }
}

impl fmt::Display for UpdatePlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(what) => write!(f, "UPDATE with {what} is not supported"),
            Self::Table(reason) => write!(f, "{reason}"),
            Self::TableNotFound(table) => {
                write!(f, "relation \"{table}\" does not exist")
            }
            Self::UnknownColumn(column) => {
                write!(f, "column \"{column}\" of relation does not exist")
            }
            Self::DuplicateAssignment(column) => {
                write!(f, "multiple assignments to same column \"{column}\"")
            }
            Self::Assignment(error) => write!(f, "{error}"),
            Self::IdentityChanged { table } => write!(
                f,
                "relation \"{table}\" was dropped and recreated; reparse the statement"
            ),
            Self::MissingSnapshotHandle => write!(
                f,
                "the session has no LakeSoul fixed-snapshot handle; a statement \
                 snapshot cannot be pinned"
            ),
            Self::DataFusion(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for UpdatePlanError {}

impl From<DataFusionError> for UpdatePlanError {
    fn from(error: DataFusionError) -> Self {
        Self::DataFusion(error)
    }
}

/// Reject clauses LakeSoul's update path does not express.
pub fn reject_clauses(update: &Update) -> Result<(), UpdatePlanError> {
    if update.from.is_some() {
        return Err(UpdatePlanError::Unsupported("UPDATE ... FROM".to_string()));
    }
    if update.output.is_some() {
        return Err(UpdatePlanError::Unsupported("an OUTPUT clause".to_string()));
    }
    if update.or.is_some() {
        return Err(UpdatePlanError::Unsupported(
            "OR REPLACE/IGNORE".to_string(),
        ));
    }
    if !update.order_by.is_empty() {
        return Err(UpdatePlanError::Unsupported("ORDER BY".to_string()));
    }
    if update.limit.is_some() {
        return Err(UpdatePlanError::Unsupported("LIMIT".to_string()));
    }
    if !update.optimizer_hints.is_empty() {
        return Err(UpdatePlanError::Unsupported("optimizer hints".to_string()));
    }
    if !update.table.joins.is_empty() {
        return Err(UpdatePlanError::Unsupported("joins".to_string()));
    }
    Ok(())
}

/// Plan one `UPDATE` against `table_ref`.
///
/// With [`SnapshotMode::Capture`] the target's partition versions are read
/// from the primary before anything scans files, and the snapshot is installed
/// in the session config so every scan of the same table in this statement
/// (including subqueries) replays it. The commit validates those same
/// versions; a concurrent commit fails the statement with a retryable
/// conflict instead of rebasing it.
pub async fn plan_update(
    session: &SessionContext,
    update: &Update,
    table_ref: TableReference,
    mode: SnapshotMode,
) -> Result<PlannedUpdate, UpdatePlanError> {
    reject_clauses(update)?;

    let table_name = written_table_name(&update.table, &table_ref)?;
    let provider = session
        .table_provider(table_ref.clone())
        .await
        .map_err(|error| {
            if is_table_not_found(&error) {
                UpdatePlanError::TableNotFound(table_name.clone())
            } else {
                UpdatePlanError::DataFusion(error)
            }
        })?;
    let provider_source = Arc::clone(&provider);
    let provider: &dyn std::any::Any = provider.as_ref();
    let provider = provider
        .downcast_ref::<LakeSoulTableProvider>()
        .ok_or_else(|| {
            UpdatePlanError::Unsupported(
                "a target relation that is not a LakeSoul table".to_string(),
            )
        })?;

    // Re-read the durable definition from the primary. The catalog provider
    // (and the io config derived from it) may come from a replica or a cached
    // view; the effective CDC/append-only/no-key verdict must reflect the
    // committed definition even when the scan will match no rows.
    let authoritative = match provider.primary_table_info().await {
        Ok(info) => info,
        // Only a genuinely missing row means the analysed identity is gone;
        // network, permission and database failures stay their own error.
        Err(lakesoul_metadata::error::LakeSoulMetaDataError::NotFound(_)) => {
            return Err(UpdatePlanError::IdentityChanged {
                table: provider.table_info().table_name.clone(),
            });
        }
        Err(error) => {
            return Err(UpdatePlanError::DataFusion(DataFusionError::External(
                Box::new(error),
            )));
        }
    };
    let provider_info = provider.table_info();
    if !crate::write_mode::same_table_definition(&authoritative, &provider_info) {
        return Err(UpdatePlanError::IdentityChanged {
            table: provider_info.table_name.clone(),
        });
    }
    let durable_reason = LakeSoulTableProvider::update_unsupported_for(
        &authoritative,
        provider.has_custom_merge_operators(),
    );
    // The durable properties are not the only source of the effective
    // configuration: a provider built by a native front end may carry CDC /
    // merge settings directly in its io config without repeating them as
    // table properties. Ask the instance as well so no native CDC provider
    // bypasses the refusal.
    let instance_reason = provider.update_unsupported();
    let cdc = matches!(durable_reason, Some(UpdateUnsupported::Cdc))
        || matches!(instance_reason, Some(UpdateUnsupported::Cdc));
    for reason in [durable_reason, instance_reason].into_iter().flatten() {
        if reason != UpdateUnsupported::Cdc {
            return Err(UpdatePlanError::Table(reason));
        }
    }

    let schema = provider.schema();
    let primary_keys = provider
        .primary_key_columns()
        .iter()
        .map(|column| column.to_lowercase())
        .collect::<Vec<_>>();
    let range_partitions = provider
        .range_partition_columns()
        .iter()
        .map(|column| column.to_lowercase())
        .collect::<Vec<_>>();

    // A CDC table records changes as row versions: the old key gets a
    // tombstone and the new row gets an insert marker. The change column is
    // reserved for those markers and cannot also be an assignment target.
    let cdc_column = if cdc {
        let requested = {
            let configured = provider.io_config.cdc_column();
            if configured.trim().is_empty() {
                "rowKinds".to_string()
            } else {
                configured
            }
        };
        let field = schema
            .fields()
            .iter()
            .find(|field| field.name().eq_ignore_ascii_case(&requested))
            .ok_or_else(|| {
                UpdatePlanError::Unsupported(format!(
                    "a CDC table whose change column \"{requested}\" is not in the schema"
                ))
            })?;
        if !matches!(
            field.data_type(),
            arrow::datatypes::DataType::Utf8
                | arrow::datatypes::DataType::LargeUtf8
                | arrow::datatypes::DataType::Utf8View
        ) {
            return Err(UpdatePlanError::Unsupported(
                "a CDC change column that is not a text column".to_string(),
            ));
        }
        if primary_keys
            .iter()
            .chain(range_partitions.iter())
            .any(|column| column.eq_ignore_ascii_case(field.name()))
        {
            return Err(UpdatePlanError::Unsupported(
                "a CDC change column that is also a key or partition column".to_string(),
            ));
        }
        Some(field.name().clone())
    } else {
        None
    };

    // Resolve every assignment target against the table schema first, so a
    // key/partition column or an unknown column is refused before planning.
    let mut assigned: BTreeMap<usize, Expr> = BTreeMap::new();
    for assignment in &update.assignments {
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            return Err(UpdatePlanError::Unsupported(
                "a tuple assignment".to_string(),
            ));
        };
        let (index, column) = resolve_column(name, &schema)?;
        if cdc_column
            .as_deref()
            .is_some_and(|change| change.eq_ignore_ascii_case(&column))
        {
            return Err(UpdatePlanError::Unsupported(
                "an assignment to the CDC change column".to_string(),
            ));
        }
        if primary_keys.contains(&column) || range_partitions.contains(&column) {
            return Err(UpdatePlanError::Unsupported(format!(
                "an assignment to key or partition column \"{column}\""
            )));
        }
        if assigned.insert(index, assignment.value.clone()).is_some() {
            return Err(UpdatePlanError::DuplicateAssignment(column));
        }
    }

    let new_query = full_row_query(update, &schema, &assigned);
    // On a CDC table the logical row is written twice: the old key first with
    // a `delete` marker, then the new row with an `insert` marker. Both
    // versions come from one scan that evaluates `WHERE` once per row
    // (`cdc_pair_query`), which `cdc_versions` then expands into the two
    // rows. Two separate scans could disagree on a volatile or
    // non-deterministic predicate, leaving a tombstone without its new row.
    let (write_query, returning_query) = match &cdc_column {
        Some(change) => (
            cdc_pair_query(update, &schema, &assigned),
            with_cdc_marker(new_query, change, "insert"),
        ),
        None => (new_query.clone(), new_query),
    };
    // Plan the new-row query before wrapping it in the insert DML, then
    // OPTIMIZE it, so the assignment and predicate expressions get normal
    // query treatment. `RuntimeSubqueryGuard` keeps an uncorrelated scalar
    // subquery executable in a distributed session and lives through commit.
    let returning_plan = session
        .state()
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Query(
            Box::new(returning_query),
        ))))
        .await?;
    // `PlanOnly` (extended Parse) never executes these plans - Execute re-plans
    // with `Capture` - so only an executing statement changes session state.
    let subquery_guard = (mode == SnapshotMode::Capture
        && plan_contains_subquery(&returning_plan))
    .then(|| RuntimeSubqueryGuard::install(session));
    let returning_plan = session.state().optimize(&returning_plan)?;
    // Check every assignment against the new-row plan before the write plan
    // is built: a CDC write plan casts the new values itself, so an
    // optimizer that folds a failing cast must not turn a PostgreSQL
    // assignment error into an internal one.
    let source_schema = returning_plan.schema().clone();
    for (index, value) in &assigned {
        let field = schema.field(*index);
        check_assignment(value, field, source_schema.field(*index).data_type())?;
    }
    let write_plan = session
        .state()
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Query(
            Box::new(write_query),
        ))))
        .await?;
    let write_plan = match &cdc_column {
        Some(change) => {
            cdc_versions(write_plan, &schema, &assigned, change, &primary_keys)?
        }
        None => write_plan,
    };
    let write_plan = session.state().optimize(&write_plan)?;

    let projection_schema: datafusion::common::DFSchemaRef =
        Arc::new(datafusion::common::DFSchema::try_from_qualified_schema(
            table_ref.clone(),
            schema.as_ref(),
        )?);
    let mut projection = Vec::with_capacity(schema.fields().len());
    for (index, target) in schema.fields().iter().enumerate() {
        let source = source_schema.field(index);
        let expr = DfExpr::Column(Column::new_unqualified(source.name()));
        projection.push(if source.data_type() != target.data_type() {
            expr.cast_to(target.data_type(), &source_schema)?
                .alias(target.name())
        } else {
            expr.alias(target.name())
        });
    }
    let build_input = |plan: LogicalPlan| -> Result<Arc<LogicalPlan>, DataFusionError> {
        Ok(Arc::new(LogicalPlan::Projection(
            Projection::try_new_with_schema(
                projection.clone(),
                Arc::new(plan),
                Arc::clone(&projection_schema),
            )?,
        )))
    };
    let write_input = build_input(write_plan)?;
    let wants_returning = update.returning.is_some();
    let returning_input = wants_returning
        .then(|| build_input(returning_plan))
        .transpose()?;
    let source = Arc::new(DefaultTableSource::new(Arc::clone(&provider_source)))
        as Arc<dyn TableSource>;
    let plan = LogicalPlanBuilder::insert_into(
        write_input.as_ref().clone(),
        table_ref.clone(),
        source,
        InsertOp::Replace,
    )?
    .build()?;

    let identity = UpdateIdentity {
        table_id: provider.table_info().table_id.clone(),
        table_namespace: provider.table_info().table_namespace.clone(),
        table_name: provider.table_info().table_name.clone(),
    };
    // `statement_to_plan` resolves the target again; if a DROP/recreate slipped
    // between the analysis above and that resolution, the plan belongs to
    // another table identity. Never hand it a snapshot captured for the old one.
    if let Some(planned) = planned_table_info(&plan)
        && !crate::write_mode::same_table_definition(&authoritative, &planned)
    {
        return Err(UpdatePlanError::IdentityChanged {
            table: identity.table_name,
        });
    }

    let mut snapshot = None;
    let mut snapshot_guard = None;
    if mode == SnapshotMode::Capture {
        let captured = provider.primary_snapshot().await.map_err(|report| {
            UpdatePlanError::DataFusion(DataFusionError::External(
                report.into_boxed_error(),
            ))
        })?;
        let handle = session
            .state()
            .config()
            .get_extension::<LakeSoulFixedSnapshot>()
            .ok_or(UpdatePlanError::MissingSnapshotHandle)?;
        let installed = handle.set(FixedSnapshot {
            table_id: identity.table_id.clone(),
            table_namespace: identity.table_namespace.clone(),
            table_name: identity.table_name.clone(),
            table_info: Arc::new(authoritative.clone()),
            partitions: Arc::clone(&captured),
            // Strict on CDC tables too. The tombstone and the new row were
            // computed from this snapshot: the `WHERE`, the `SET` expressions
            // and every unassigned column read the old row. Rebasing them
            // over a peer's commit to the same key would drop the peer's
            // change or bring back a key it deleted, so any version move is a
            // `40001` conflict and the client retries the statement.
            commit_kind: crate::write_mode::FixedSnapshotCommitKind::Strict,
        });
        snapshot = Some(captured);
        snapshot_guard = Some(installed);
    }

    Ok(PlannedUpdate {
        plan,
        identity,
        snapshot,
        returning_input,
        returning_schema: wants_returning.then(|| schema.clone()),
        versions_per_row: if cdc { 2 } else { 1 },
        _snapshot_guard: snapshot_guard,
        _subquery_guard: subquery_guard,
    })
}

/// Parse and plan one `UPDATE` statement.
///
/// Convenience for non-wire front ends and tests: the statement text is parsed
/// with DataFusion's PostgreSQL dialect (the same grammar the wire front end
/// uses), then handed to [`plan_update`]. `table_ref` is the resolved target
/// the caller wants the statement bound to.
pub async fn plan_update_sql(
    session: &SessionContext,
    sql: &str,
    table_ref: TableReference,
    mode: SnapshotMode,
) -> Result<PlannedUpdate, UpdatePlanError> {
    let statement = session
        .state()
        .sql_to_statement(sql, &datafusion::common::config::Dialect::PostgreSQL)?;
    let DfStatement::Statement(statement) = statement else {
        return Err(UpdatePlanError::Unsupported(
            "a statement that is not UPDATE".to_string(),
        ));
    };
    let Statement::Update(update) = *statement else {
        return Err(UpdatePlanError::Unsupported(
            "a statement that is not UPDATE".to_string(),
        ));
    };
    plan_update(session, &update, table_ref, mode).await
}

/// Build `SELECT <full new row> FROM <target> [WHERE ...]`.
///
/// Every column is referenced by an explicitly quoted identifier: LakeSoul
/// stores case-folded names and a column may be a keyword or contain
/// characters an unquoted identifier cannot express (or be named like
/// `rowKinds`). Quoting preserves the exact stored spelling instead of letting
/// the parser re-fold or mis-parse it.
/// A bare placeholder has no type until bind time, which leaves the
/// projected column's type (and a CDC update's old/new `CASE`) ambiguous to
/// the optimizer. Give it the target column's SQL type in the projected
/// expression; the enclosing DML projection still applies the final
/// assignment cast.
fn typed_assignment(value: Expr, field: &Field) -> Expr {
    let is_placeholder = matches!(
        &value,
        Expr::Value(ValueWithSpan {
            value: Value::Placeholder(_),
            ..
        })
    );
    if !is_placeholder {
        return value;
    }
    use arrow::datatypes::DataType as ArrowType;
    let data_type = match field.data_type() {
        ArrowType::Int64 | ArrowType::UInt64 => SqlDataType::BigInt(None),
        ArrowType::Int32 | ArrowType::UInt32 => SqlDataType::Int(None),
        ArrowType::Int16 | ArrowType::Int8 | ArrowType::UInt16 | ArrowType::UInt8 => {
            SqlDataType::SmallInt(None)
        }
        ArrowType::Float64 => SqlDataType::DoublePrecision,
        ArrowType::Float32 => SqlDataType::Real,
        ArrowType::Boolean => SqlDataType::Boolean,
        ArrowType::Date32 | ArrowType::Date64 => SqlDataType::Date,
        ArrowType::Timestamp(_, _) => SqlDataType::Timestamp(None, TimezoneInfo::None),
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => SqlDataType::Text,
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => {
            SqlDataType::Bytea
        }
        _ => SqlDataType::Text,
    };
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(value),
        data_type,
        array: false,
        format: None,
    }
}

fn full_row_query(
    update: &Update,
    schema: &arrow::datatypes::Schema,
    assigned: &BTreeMap<usize, Expr>,
) -> Query {
    let projection = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            // Every item is explicitly aliased to its target column with a
            // quoted identifier. Without the alias, `SET a = b` would project
            // `b, b` and repeated expressions would share a generated name,
            // making the later by-name projection ambiguous. The quoted alias
            // also keeps the stored spelling intact.
            let alias = Ident::with_quote('"', field.name());
            let expr = match assigned.get(&index) {
                Some(value) => typed_assignment(value.clone(), field),
                None => Expr::Identifier(alias.clone()),
            };
            SelectItem::ExprWithAlias { expr, alias }
        })
        .collect();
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
            from: vec![update.table.clone()],
            lateral_views: Vec::new(),
            prewhere: None,
            selection: update.selection.clone(),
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

/// Base name of the hidden version column of a CDC update's write plan: 0 for
/// the tombstone, 1 for the new row. It orders the pair inside one key and is
/// projected away before the write, so it never reaches the table schema.
/// [`cdc_versions`] extends it when a table column already has this name.
const CDC_ORDER_COLUMN: &str = "__lakesoul_cdc_write_order";

/// Name of column `index`'s old value in [`cdc_pair_query`].
fn cdc_old_column(index: usize) -> String {
    format!("__lakesoul_cdc_old_{index}")
}

/// Name of assigned column `index`'s new value in [`cdc_pair_query`].
fn cdc_new_column(index: usize) -> String {
    format!("__lakesoul_cdc_new_{index}")
}

/// `SELECT <old values>, <new values> FROM <target> [WHERE ...]` for a CDC
/// update: one scan that feeds both versions of every matched row, so `WHERE`
/// and any subquery in it are evaluated once per row. Every column is
/// projected as its old value, and an assigned column also as its new value.
fn cdc_pair_query(
    update: &Update,
    schema: &arrow::datatypes::Schema,
    assigned: &BTreeMap<usize, Expr>,
) -> Query {
    let mut projection = Vec::with_capacity(schema.fields().len() + assigned.len());
    for (index, field) in schema.fields().iter().enumerate() {
        projection.push(SelectItem::ExprWithAlias {
            expr: Expr::Identifier(Ident::with_quote('"', field.name())),
            alias: Ident::with_quote('"', cdc_old_column(index)),
        });
        if let Some(value) = assigned.get(&index) {
            projection.push(SelectItem::ExprWithAlias {
                expr: typed_assignment(value.clone(), field),
                alias: Ident::with_quote('"', cdc_new_column(index)),
            });
        }
    }
    let mut query = full_row_query(update, schema, assigned);
    if let SetExpr::Select(select) = query.body.as_mut() {
        select.projection = projection;
    }
    query
}

/// Expand each row of [`cdc_pair_query`] into its two CDC versions.
///
/// A two-row `VALUES` (0 = tombstone, 1 = new row) is the left side of a
/// cross join, which the join buffers, so the scan on the right streams
/// through. The tombstone takes every old value (already of the column type)
/// and the new row the assigned new values, cast to the column type like the
/// DML projection casts a non-CDC update's new values; the change column gets
/// the version's marker.
/// The rows are sorted by key and then version, so each key's tombstone
/// precedes its new row.
fn cdc_versions(
    pairs: LogicalPlan,
    schema: &arrow::datatypes::Schema,
    assigned: &BTreeMap<usize, Expr>,
    change_column: &str,
    primary_keys: &[String],
) -> Result<LogicalPlan, DataFusionError> {
    // The version column is projected next to every table column, so its
    // name must not match one of them.
    let order_column = crate::planner::upsert::hidden_column(schema, CDC_ORDER_COLUMN);
    let versions = LogicalPlanBuilder::values(vec![vec![lit(0i64)], vec![lit(1i64)]])?
        .project(vec![ident("column1").alias(&order_column)])?
        .build()?;
    let tombstone = ident(&order_column).eq(lit(0i64));
    let mut columns = Vec::with_capacity(schema.fields().len() + 1);
    for (index, field) in schema.fields().iter().enumerate() {
        let old = ident(cdc_old_column(index));
        let value = if field.name() == change_column {
            cast(
                when(tombstone.clone(), lit("delete")).otherwise(lit("insert"))?,
                field.data_type().clone(),
            )
        } else if assigned.contains_key(&index) {
            when(tombstone.clone(), old).otherwise(cast(
                ident(cdc_new_column(index)),
                field.data_type().clone(),
            ))?
        } else {
            old
        };
        columns.push(value.alias(field.name()));
    }
    columns.push(ident(&order_column));
    let mut order = Vec::with_capacity(primary_keys.len() + 1);
    for key in primary_keys {
        let field = schema
            .fields()
            .iter()
            .find(|field| field.name().eq_ignore_ascii_case(key))
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "primary key column \"{key}\" is not in the schema"
                ))
            })?;
        order.push(ident(field.name()).sort(true, false));
    }
    order.push(ident(&order_column).sort(true, false));
    LogicalPlanBuilder::from(versions)
        .cross_join(pairs)?
        .project(columns)?
        .sort(order)?
        .build()
}

/// Force a CDC change marker on a full-row query. The marker replaces the
/// projection item for the change column; every other value comes from the
/// same pinned live-row scan.
fn with_cdc_marker(mut query: Query, change_column: &str, marker: &str) -> Query {
    if let SetExpr::Select(select) = query.body.as_mut() {
        for item in select.projection.iter_mut() {
            if let SelectItem::ExprWithAlias { expr, alias } = item
                && alias.value == change_column
            {
                *expr = Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(marker.to_string()),
                    span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
                });
            }
        }
    }
    query
}

/// The full definition of a planned `INSERT`/`UPDATE` DML target, when it is
/// a LakeSoul table.
fn planned_table_info(
    plan: &LogicalPlan,
) -> Option<Arc<lakesoul_metadata_proto::entity::TableInfo>> {
    let LogicalPlan::Dml(datafusion::logical_expr::dml::DmlStatement { target, .. }) =
        plan
    else {
        return None;
    };
    let provider = source_as_provider(target).ok()?;
    let provider: &dyn std::any::Any = provider.as_ref();
    provider
        .downcast_ref::<LakeSoulTableProvider>()
        .map(|provider| provider.table_info())
}

fn original_table_name(table: &TableWithJoins) -> Result<ObjectName, UpdatePlanError> {
    match &table.relation {
        TableFactor::Table { name, .. } => Ok(name.clone()),
        _ => Err(UpdatePlanError::Unsupported(
            "an UPDATE target that is not a table".to_string(),
        )),
    }
}

fn written_table_name(
    table: &TableWithJoins,
    reference: &TableReference,
) -> Result<String, UpdatePlanError> {
    let _ = original_table_name(table)?;
    Ok(reference.to_string())
}

/// Resolve one assignment target the way PostgreSQL resolves identifiers: an
/// unquoted name is case-folded to lower case, a quoted name must match the
/// stored column exactly.
fn resolve_column(
    name: &ObjectName,
    schema: &arrow::datatypes::Schema,
) -> Result<(usize, String), UpdatePlanError> {
    let [part] = name.0.as_slice() else {
        return Err(UpdatePlanError::Unsupported(format!(
            "multi-part assignment column {name}"
        )));
    };
    let ident = part.as_ident().ok_or_else(|| {
        UpdatePlanError::Unsupported(format!("assignment column {part}"))
    })?;
    let wanted = match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    };
    let index = schema
        .fields()
        .iter()
        .position(|field| field.name() == &wanted)
        .ok_or_else(|| UpdatePlanError::UnknownColumn(wanted.clone()))?;
    Ok((index, schema.field(index).name().to_lowercase()))
}

/// Check one assignment expression against the target column with the shared
/// PostgreSQL assignment rules (the same module the INSERT analyser uses).
fn check_assignment(
    value: &Expr,
    target: &Field,
    source: &arrow::datatypes::DataType,
) -> Result<(), UpdatePlanError> {
    if let Some(result) = crate::pg_insert_analysis::check_array_literal(value, target) {
        return result.map_err(UpdatePlanError::Assignment);
    }
    match pg_assignment::literal(value) {
        Some(literal) => pg_assignment::check_literal(literal, target)
            .map_err(UpdatePlanError::Assignment),
        None => pg_assignment::ensure_assignment(source, target)
            .map_err(UpdatePlanError::Assignment),
    }
}

fn is_table_not_found(error: &DataFusionError) -> bool {
    let message = error.to_string();
    message.contains("No table named") || message.contains("does not exist")
}
