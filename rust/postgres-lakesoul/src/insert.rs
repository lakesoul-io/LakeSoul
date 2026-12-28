// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `INSERT` for the SQL front end.
//!
//! The statement is claimed at Parse (so the plan is built from a rewritten
//! AST) and at Execute (so the parameters are substituted, the rows are
//! executed and the outcome is mapped to PostgreSQL's SQLSTATEs). The write
//! itself is the native LakeSoul sink: a plain `INSERT` into a primary-key
//! table is insert-only and rejects duplicate keys, while `ON CONFLICT DO
//! NOTHING` drops the conflicting rows. `ON CONFLICT ... DO UPDATE` is
//! planned by [`lakesoul_datafusion::planner::upsert`]; this module only
//! routes it there.
//!
//! `INSERT ... RETURNING` evaluates the write's input plan a second time,
//! before the write, and projects the returned rows from it. That is only
//! sound when the source produces the same rows twice, so a source that reads
//! a table or calls a non-immutable function is refused; `VALUES` of literals
//! and parameters, and a `SELECT` of them, qualify.
//!
//! `COPY ... FROM STDIN` uses the same write path through
//! [`execute_copy_write`]: it plans the `Dml` node directly from a streaming
//! table fed by the decoded rows instead of going through a SQL `INSERT`. The
//! stream is process-local, so the write runs on the coordinator even when the
//! connection has distributed workers; only reads distribute the loaded
//! table.
//!
//! A write inside a transaction block is staged: its files are recorded in the
//! block and published by `COMMIT`, so `ROLLBACK` can still undo it. A
//! multi-statement simple-query message outside an explicit block runs in an
//! implicit transaction whose writes are staged and published (or discarded)
//! when the whole message ends.
//!
//! Two outcomes need care. A statement that loses a race with a concurrent
//! writer is reported as `40001` (serialization failure, retryable), because
//! LakeSoul detects the lost race at snapshot validation and cannot tell
//! whether the winner inserted the same key; a retry reports `23505` once the
//! conflict is a plain duplicate key. Index auto-maintenance runs after the
//! metadata commit, so a failed vector/text index build still returns an
//! error even though the rows are committed and visible.
//!
//! Before planning, the statement is analysed the way PostgreSQL analyses it:
//! the source must line up with the target columns (`42601`), a no-list
//! source shorter than the table is completed with NULLs for the unlisted
//! columns, an untyped string literal is converted to the target type
//! (`22P02` when it does not convert), and every other expression must be
//! assignment-castable (`42804`). `SELECT` expression casts keep their own
//! documented boundary.  A pgvector text literal (`'[1,2,3]'` or
//! `'[1,2,3]'::vector(3)`) in a `VALUES` row is rewritten to a float array
//! before this analysis, so it can target a `FixedSizeList` column.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, ParamValues, ScalarValue};
use datafusion::datasource::DefaultTableSource;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ExprSchemable;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    Expr as DfExpr, LogicalPlan, LogicalPlanBuilder, Projection, TableSource,
};
use datafusion::prelude::{SessionContext, col};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{
    Array, ArrayElemTypeDef, AssignmentTarget, ConflictTarget, DataType as SqlDataType,
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, Insert, LambdaFunction, LambdaFunctionParameter,
    LambdaSyntax, ObjectName, ObjectNamePart, OnConflictAction, OnInsert,
    OneOrManyWithParens, SelectItem, SetExpr, Statement, TableObject, UnaryOperator,
    Value,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::arrow_pg::datatypes::arrow_schema_to_pg_fields;
use datafusion_postgres::arrow_pg::datatypes::df::parse_vector_text;
use datafusion_postgres::arrow_pg::encode_recordbatch;
use datafusion_postgres::datafusion_pg_catalog::sql::is_vector_type;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::api::portal::Format;
use datafusion_postgres::pgwire::api::results::{
    FieldInfo, QueryResponse, Response, Tag,
};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::response::{
    CommandComplete, TransactionStatus,
};

use futures::stream;
use lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider;
use lakesoul_datafusion::federation::FederationTableProvider;
use lakesoul_datafusion::federation::external_file::ExternalFileTableProvider;
use lakesoul_datafusion::pg_insert_analysis;
use lakesoul_datafusion::planner::upsert::{
    SnapshotMode as UpsertSnapshotMode, UpsertPlanError, plan_upsert_with_policy,
};
use lakesoul_datafusion::write_mode::{
    ConflictMode, LakeSoulWriteMode, WriteConflict, WriteViolation,
};
use tokio_postgres::error::SqlState;

use crate::ddl::{feature_not_supported, normalize_column_ident, normalize_ident};
use crate::pg_error::{
    classify_error, metadata_retry_sqlstate, sqlstate_error, user_error,
};
use crate::server::{ConnectionSession, ResultFormatCell};

/// SQLSTATE `undefined_table`.
const UNDEFINED_TABLE: &str = "42P01";
/// SQLSTATE `undefined_column`.
const UNDEFINED_COLUMN: &str = "42703";
/// SQLSTATE `invalid_schema_name`.
/// SQLSTATE `invalid_catalog_name`.
const INVALID_CATALOG_NAME: &str = "3D000";
/// SQLSTATE `invalid_column_reference` (no unique constraint for the target).
const NO_UNIQUE_CONSTRAINT: &str = "42P10";

pub(crate) struct InsertStatementHook;

impl QueryHook for InsertStatementHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let insert = extract(statement)?;
            Some(
                async {
                    let (status, database) = request_context(client)?;
                    if let Some(shape) = crate::json_insert::detect(insert) {
                        let json = crate::json_insert::json_from_params(&shape, None)?;
                        return crate::json_insert::execute(
                            insert,
                            &json,
                            session_context,
                            status,
                            &database,
                            &Format::UnifiedText,
                        )
                        .await;
                    }
                    if is_do_update(insert) || is_do_nothing_returning(insert) {
                        run_upsert(
                            insert,
                            session_context,
                            status,
                            &database,
                            &Format::UnifiedText,
                        )
                        .await
                    } else {
                        run(
                            insert,
                            session_context,
                            status,
                            &database,
                            &Format::UnifiedText,
                        )
                        .await
                    }
                }
                .await,
            )
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            let insert = extract(statement)?;
            Some(
                async {
                    let (status, database) = request_context(client)?;
                    if crate::json_insert::detect(insert).is_some() {
                        return crate::json_insert::parse_plan(
                            insert,
                            session_context,
                            status,
                            &database,
                        )
                        .await;
                    }
                    if is_do_update(insert) || is_do_nothing_returning(insert) {
                        reject_transaction(status, session_context, "INSERT")?;
                        let planned = prepare_upsert(
                            insert,
                            session_context,
                            &database,
                            UpsertSnapshotMode::PlanOnly,
                        )
                        .await?;
                        if let Some(projection) = upsert_returning_plan(insert, &planned)?
                        {
                            return Ok(projection);
                        }
                        return Ok(planned.plan.clone());
                    }
                    let target =
                        prepare(insert, session_context, status, &database).await?;
                    if target.returning.is_some() {
                        returning_plan(&target, session_context).await
                    } else {
                        plan_target(&target, session_context).await
                    }
                }
                .await,
            )
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        logical_plan: &'a LogicalPlan,
        params: &'a ParamValues,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            let insert = extract(statement)?;
            Some(
                async {
                    let (status, database) = request_context(client)?;
                    if let Some(shape) = crate::json_insert::detect(insert) {
                        let json =
                            crate::json_insert::json_from_params(&shape, Some(params))?;
                        return crate::json_insert::execute(
                            insert,
                            &json,
                            session_context,
                            status,
                            &database,
                            &current_result_format(client),
                        )
                        .await;
                    }
                    if is_do_update(insert) || is_do_nothing_returning(insert) {
                        reject_transaction(status, session_context, "INSERT")?;
                        // The Parse-time plan names the table the client prepared.
                        // The planner's own catalog lookup is the authoritative
                        // one: comparing against the identity it captured closes
                        // the window in which a concurrent DROP / same-name CREATE
                        // could slip between a separate validation lookup and the
                        // planner's lookup, validating one table and writing the
                        // other.
                        let parsed = plan_table_id(logical_plan);
                        let (table_ref, table_name) =
                            target_reference(&insert.table, &database)?;
                        let planned = match prepare_upsert(
                            insert,
                            session_context,
                            &database,
                            UpsertSnapshotMode::Capture,
                        )
                        .await
                        {
                            Ok(planned) => planned,
                            Err(error) => {
                                // Some replacements are refused before the planner
                                // can report an identity (missing, non-LakeSoul,
                                // CDC, ...). The prepared target is still gone, so
                                // report the stale identity instead of the new
                                // table's error.
                                if let Some(parsed) = parsed.as_deref() {
                                    match resolved_table_id(session_context, &table_ref)
                                        .await
                                    {
                                        Ok(Some(current)) if current == parsed => {}
                                        Ok(_) => {
                                            return Err(stale_upsert_error(&table_name));
                                        }
                                        // The catalog cannot tell: keep the
                                        // planner's error rather than inventing a
                                        // stale-target one.
                                        Err(_) => {}
                                    }
                                }
                                return Err(error);
                            }
                        };
                        if let Some(parsed) = parsed.as_deref()
                            && planned.identity.table_id != parsed
                        {
                            return Err(stale_upsert_error(&table_name));
                        }
                        check_bound_values(insert, &planned.plan, params)?;
                        let returning = upsert_returning_rows(
                            insert,
                            &planned,
                            &database,
                            Some(params),
                            &current_result_format(client),
                            session_context,
                        )
                        .await?;
                        return execute_upsert(
                            &planned,
                            Some(params),
                            session_context,
                            returning,
                        )
                        .await;
                    }
                    let target =
                        prepare(insert, session_context, status, &database).await?;
                    // The Parse-time plan carries the result schema for RETURNING
                    // (`Describe` needs it), not the DML node to execute. Build the
                    // write plan again only in that case; a plain prepared INSERT
                    // keeps using the plan it parsed with.
                    let write_plan = if target.returning.is_some() {
                        plan_target(&target, session_context).await?
                    } else {
                        logical_plan.clone()
                    };
                    check_bound_values(insert, &write_plan, params)?;
                    let write_plan = bind_insert(write_plan, params)?;
                    let write_plan = crate::policy_rules::guard_insert(
                        session_context,
                        &database,
                        insert,
                        write_plan,
                    )
                    .await?;
                    let returning = execute_returning(
                        &target,
                        &write_plan,
                        &database,
                        &current_result_format(client),
                        session_context,
                    )
                    .await?;
                    if let TargetKind::LakeSoul(mode) = target.kind {
                        write_mode(session_context)?.set(mode);
                    }
                    let (rows, tag) =
                        execute_insert_plan(write_plan, session_context).await?;
                    match returning {
                        Some((fields, batches)) => {
                            returning_response(fields, batches, rows)
                        }
                        None => Ok(Response::Execution(tag.with_rows(rows))),
                    }
                }
                .await,
            )
        })
    }
}

pub(crate) fn extract(statement: &Statement) -> Option<&Insert> {
    match statement {
        Statement::Insert(insert) => Some(insert),
        _ => None,
    }
}

/// Whether the statement is the general upsert path (`DO UPDATE`).
pub(crate) fn is_do_update(insert: &Insert) -> bool {
    matches!(
        &insert.on,
        Some(OnInsert::OnConflict(conflict))
            if matches!(conflict.action, OnConflictAction::DoUpdate(_))
    )
}

/// `ON CONFLICT DO NOTHING ... RETURNING` needs the conflict-aware planner;
/// plain `DO NOTHING` without a row stream keeps the sink's skip path.
fn is_do_nothing_returning(insert: &Insert) -> bool {
    insert.returning.is_some()
        && matches!(
            &insert.on,
            Some(OnInsert::OnConflict(conflict))
                if matches!(conflict.action, OnConflictAction::DoNothing)
        )
}

pub(crate) async fn prepare_upsert(
    insert: &Insert,
    session_context: &SessionContext,
    database: &str,
    mode: UpsertSnapshotMode,
) -> PgWireResult<lakesoul_datafusion::planner::upsert::PlannedUpsert> {
    let (table_ref, table_name) = target_reference(&insert.table, database)?;
    let pg_schema = table_ref
        .schema()
        .unwrap_or(lakesoul_metadata::PUBLIC_PG_SCHEMA);
    let table_bare = table_ref.table().to_string();
    let mut rewritten = insert.clone();
    let mut policy = None;
    let provider = session_context.table_provider(table_ref.clone()).await.ok();
    let lakesoul_target = provider.as_ref().is_some_and(|provider| {
        let any: &dyn std::any::Any = provider.as_ref();
        any.downcast_ref::<LakeSoulTableProvider>().is_some()
    });
    if lakesoul_target && is_do_nothing_returning(insert) {
        // DO NOTHING only inserts. A table-level `rw` covers every column;
        // otherwise the INSERT column grants decide, and RETURNING's SELECT
        // grants are checked separately on the returned rows.
        let schema = provider.as_ref().expect("checked above").schema();
        let columns = crate::policy_rules::insert_columns(insert, &schema)?
            .into_iter()
            .filter(|column| schema.index_of(column).is_ok())
            .collect::<Vec<_>>();
        crate::acl::require_table_insert(
            session_context,
            database,
            pg_schema,
            &table_bare,
            &columns,
        )
        .await?;
    } else {
        crate::acl::require_table_write(
            session_context,
            database,
            pg_schema,
            &table_bare,
        )
        .await?;
    }
    if let Some(provider) = provider {
        rewrite_target_literals(&mut rewritten, &provider.schema())?;
        let any: &dyn std::any::Any = provider.as_ref();
        if let Some(lakesoul) = any.downcast_ref::<LakeSoulTableProvider>() {
            if crate::alter::is_ivm_table(lakesoul.table_info().as_ref()) {
                return Err(crate::ddl::feature_not_supported(format!(
                    "relation \"{table_name}\" is an IVM-internal table and \
                     cannot be written by user SQL"
                )));
            }
            policy = crate::policy_rules::upsert_policy(session_context, lakesoul)?;
            if let Some(policy_session) =
                crate::policy_rules::policy_session(session_context)
            {
                // The conflict lookup must see rows hidden from SELECT;
                // INSERT/UPDATE policies are enforced by the upsert plan's
                // explicit asserts.
                policy_session.set_statement_context(
                    crate::policy_rules::PolicyContext {
                        command: lakesoul_metadata::acl::PolicyCommand::Insert,
                        target_table_id: Some(lakesoul.table_info().table_id.clone()),
                        apply_select_to_target: false,
                        skip_column_check_target: true,
                        skip_row_policy_target: true,
                    },
                );
            }
        }
    }
    plan_upsert_with_policy(session_context, &rewritten, table_ref, mode, policy)
        .await
        .map_err(upsert_plan_error)
}

fn upsert_returning_spec(
    insert: &Insert,
    planned: &lakesoul_datafusion::planner::upsert::PlannedUpsert,
) -> PgWireResult<Option<ReturningSpec>> {
    let (Some(items), Some((_, target_schema))) =
        (insert.returning.as_deref(), planned.returning())
    else {
        return Ok(None);
    };
    ReturningSpec::new(items, target_schema).map(Some)
}

/// Parse-time RETURNING plan for a `DO UPDATE` upsert.
pub(crate) fn upsert_returning_plan(
    insert: &Insert,
    planned: &lakesoul_datafusion::planner::upsert::PlannedUpsert,
) -> PgWireResult<Option<LogicalPlan>> {
    let Some(spec) = upsert_returning_spec(insert, planned)? else {
        return Ok(None);
    };
    let (input, target_schema) = planned
        .returning()
        .ok_or_else(|| internal("the upsert plan has no RETURNING input"))?;
    let projection = returning_projection_from(input, target_schema, &spec)?;
    carry_parameter_types(&planned.plan, projection).map(Some)
}

/// Evaluate an upsert's RETURNING rows from the planner's RETURNING input: the
/// conflict action applied to the same fixed snapshot the write reads, so a
/// fresh key returns its proposed row, an updated key its new row, and a key
/// the conflict `WHERE` skips nothing.
pub(crate) async fn upsert_returning_rows(
    insert: &Insert,
    planned: &lakesoul_datafusion::planner::upsert::PlannedUpsert,
    database: &str,
    params: Option<&ParamValues>,
    format: &Format,
    session_context: &SessionContext,
) -> PgWireResult<Option<ReturnedRows>> {
    let Some(spec) = upsert_returning_spec(insert, planned)? else {
        return Ok(None);
    };
    let (input, target_schema) = planned
        .returning()
        .ok_or_else(|| internal("the upsert plan has no RETURNING input"))?;
    let (table_ref, _) = target_reference(&insert.table, database)?;
    let pg_schema = table_ref
        .schema()
        .unwrap_or(lakesoul_metadata::PUBLIC_PG_SCHEMA);
    let input = crate::policy_rules::guard_returning(
        session_context,
        database,
        pg_schema,
        table_ref.table(),
        target_schema,
        &spec,
        input.clone(),
    )?;
    returning_rows_from(
        &input,
        target_schema,
        &spec,
        params,
        format,
        session_context,
    )
    .await
    .map(Some)
}

pub(crate) async fn run_upsert(
    insert: &Insert,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
    format: &Format,
) -> PgWireResult<Response> {
    // Upsert publishes through its own executor, which does not stage into the
    // block: refuse it before resolving the target, so a block never runs it.
    reject_transaction_strict(
        status,
        if is_do_update(insert) {
            "INSERT ... ON CONFLICT DO UPDATE"
        } else {
            "INSERT ... ON CONFLICT DO NOTHING ... RETURNING"
        },
    )?;
    let planned = prepare_upsert(
        insert,
        session_context,
        database,
        UpsertSnapshotMode::Capture,
    )
    .await?;
    let returning =
        upsert_returning_rows(insert, &planned, database, None, format, session_context)
            .await?;
    execute_upsert(&planned, None, session_context, returning).await
}

async fn execute_upsert(
    planned: &lakesoul_datafusion::planner::upsert::PlannedUpsert,
    params: Option<&ParamValues>,
    session_context: &SessionContext,
    returning: Option<ReturnedRows>,
) -> PgWireResult<Response> {
    let (rows, tag) = execute_upsert_plan(planned, params, session_context).await?;
    match returning {
        Some((fields, batches)) => {
            returning_response_tagged(fields, batches, format!("INSERT 0 {rows}"))
        }
        None => Ok(Response::Execution(tag.with_rows(rows))),
    }
}

/// Runs the prepared upsert and returns the written rows with the command tag.
///
/// Shared with detached jobs, which have no pgwire `Response` to fill.
async fn execute_upsert_plan(
    planned: &lakesoul_datafusion::planner::upsert::PlannedUpsert,
    params: Option<&ParamValues>,
    session_context: &SessionContext,
) -> PgWireResult<(usize, Tag)> {
    let plan = match params {
        Some(params) => planned.plan.clone().replace_params_with_values(params),
        None => Ok(planned.plan.clone()),
    }
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    // `planned` keeps the captured snapshot installed through execution.
    let dataframe = session_context
        .execute_logical_plan(plan)
        .await
        .map_err(write_error)?;
    let batches = dataframe.collect().await.map_err(write_error)?;
    Ok((rows_affected(&batches)?, Tag::new("INSERT").with_oid(0)))
}

/// The prepared statement's target table is no longer the one the client
/// parsed. PostgreSQL discards the prepared plan in this case; `42P01` is the
/// front end's established stale-target contract.
fn stale_upsert_error(table_name: &str) -> PgWireError {
    user_error(
        UNDEFINED_TABLE,
        format!(
            "relation \"{table_name}\" was dropped and recreated; reparse the statement"
        ),
    )
}

/// The `table_id` the Parse-time plan was built against.
fn plan_table_id(plan: &LogicalPlan) -> Option<String> {
    let LogicalPlan::Dml(datafusion::logical_expr::dml::DmlStatement { target, .. }) =
        plan
    else {
        return None;
    };
    let provider = datafusion::datasource::source_as_provider(target).ok()?;
    provider_table_id(provider.as_ref())
}

/// The `table_id` of a LakeSoul table, or `None` for any other provider.
pub(crate) fn provider_table_id(provider: &dyn TableProvider) -> Option<String> {
    let provider: &dyn std::any::Any = provider;
    provider
        .downcast_ref::<LakeSoulTableProvider>()
        .map(|provider| provider.table_info().table_id.clone())
}

/// The `table_id` the target name resolves to right now, if it is a LakeSoul
/// table. A missing table is `None`.
///
/// This is only used to classify a failed plan: the identity that executes is
/// always [`lakesoul_datafusion::planner::upsert::PlannedUpsert::identity`],
/// captured by the same lookup that built the plan. A separate lookup before
/// planning would be racy on its own.
async fn resolved_table_id(
    session_context: &SessionContext,
    table_ref: &datafusion::common::TableReference,
) -> PgWireResult<Option<String>> {
    let provider = match session_context.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(error) => {
            let message = error.to_string();
            if message.contains("No table named")
                || message.contains("does not exist")
                || message.contains("not found")
            {
                return Ok(None);
            }
            return Err(write_error(error));
        }
    };
    Ok(provider_table_id(provider.as_ref()))
}

fn upsert_plan_error(error: UpsertPlanError) -> PgWireError {
    match error {
        UpsertPlanError::DataFusion(error) => PgWireError::ApiError(Box::new(error)),
        other => user_error(other.sqlstate(), other.to_string()),
    }
}

/// Everything the statement's execution depends on, resolved once.
struct Target {
    kind: TargetKind,
    /// The statement to plan: `ON CONFLICT` and `RETURNING` are dropped
    /// (DataFusion refuses both) and a no-list `VALUES`/`SELECT` source
    /// shorter than the table is padded with NULLs, which is PostgreSQL's
    /// default semantics for the unlisted columns. `DO UPDATE` never reaches
    /// this path.
    statement: Insert,
    /// The resolved `RETURNING` projection, when the statement has one.
    returning: Option<ReturningSpec>,
}

enum TargetKind {
    LakeSoul(ConflictMode),
    Foreign,
    ExternalFile,
}

/// One column of an `INSERT`/`UPDATE ... RETURNING` result.
pub(crate) struct ReturningColumn {
    pub(crate) output_name: String,
    pub(crate) target_index: usize,
}

pub(crate) struct ReturningSpec {
    pub(crate) columns: Vec<ReturningColumn>,
}

impl ReturningSpec {
    pub(crate) fn new(items: &[SelectItem], schema: &SchemaRef) -> PgWireResult<Self> {
        let mut columns = Vec::new();
        for item in items {
            match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                    columns.extend(schema.fields().iter().enumerate().map(
                        |(index, field)| ReturningColumn {
                            output_name: field.name().clone(),
                            target_index: index,
                        },
                    ));
                }
                SelectItem::UnnamedExpr(expr) => {
                    let name = returning_column_name(expr)?;
                    let target_index = schema.index_of(&name).map_err(|_| {
                        user_error("42703", format!("column \"{name}\" does not exist"))
                    })?;
                    columns.push(ReturningColumn {
                        output_name: name,
                        target_index,
                    });
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let name = returning_column_name(expr)?;
                    let target_index = schema.index_of(&name).map_err(|_| {
                        user_error("42703", format!("column \"{name}\" does not exist"))
                    })?;
                    columns.push(ReturningColumn {
                        output_name: alias.value.clone(),
                        target_index,
                    });
                }
                _ => {
                    return Err(feature_not_supported(
                        "RETURNING expressions are not supported: return columns or *"
                            .to_string(),
                    ));
                }
            }
        }
        if columns.is_empty() {
            return Err(feature_not_supported(
                "RETURNING needs at least one column".to_string(),
            ));
        }
        Ok(Self { columns })
    }
}

fn returning_column_name(expr: &Expr) -> PgWireResult<String> {
    match expr {
        Expr::Identifier(ident) => {
            pg_insert_analysis::normalize_column(ident).map_err(insert_analysis_error)
        }
        Expr::CompoundIdentifier(parts) => {
            let ident = parts.last().ok_or_else(|| {
                feature_not_supported("RETURNING has an empty column name".to_string())
            })?;
            pg_insert_analysis::normalize_column(ident).map_err(insert_analysis_error)
        }
        Expr::Nested(inner) => returning_column_name(inner),
        _ => Err(feature_not_supported(
            "RETURNING expressions are not supported: return columns or *".to_string(),
        )),
    }
}

/// Builds a target and resolves its RETURNING projection against the schema.
fn target_from(
    kind: TargetKind,
    insert: &Insert,
    schema: SchemaRef,
    statement: Insert,
) -> PgWireResult<Target> {
    let returning = insert
        .returning
        .as_deref()
        .map(|items| ReturningSpec::new(items, &schema))
        .transpose()?;
    Ok(Target {
        kind,
        statement,
        returning,
    })
}

/// Connection state a hook may hold across an `await`.
pub(crate) fn request_context(
    client: &(impl ClientInfo + ?Sized),
) -> PgWireResult<(TransactionStatus, String)> {
    let session = client
        .session_extensions()
        .get::<ConnectionSession>()
        .ok_or_else(|| internal("the connection has no session"))?;
    Ok((
        client.transaction_status(),
        session.session.identity.database.clone(),
    ))
}

async fn prepare(
    insert: &Insert,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
) -> PgWireResult<Target> {
    // Only a LakeSoul table stages its metadata in a transaction block; a
    // foreign table executes remote SQL and an external file table writes
    // directly, so both are refused there (see the branches below).
    reject_unsupported(insert)?;
    let (table_ref, table_name) = target_reference(&insert.table, database)?;
    ensure_target_schema(session_context, database, &table_ref)?;
    let provider = session_context
        .table_provider(table_ref.clone())
        .await
        .map_err(|error| {
            user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table_name}\" does not exist: {error}"),
            )
        })?;
    let provider_any: &dyn std::any::Any = provider.as_ref();
    if let Some(provider) = provider_any.downcast_ref::<LakeSoulTableProvider>() {
        if crate::alter::is_ivm_table(provider.table_info().as_ref()) {
            return Err(crate::ddl::feature_not_supported(format!(
                "relation \"{table_name}\" is an IVM-internal table and cannot \
                 be written by user SQL"
            )));
        }
        let schema = provider.schema();
        let columns: Vec<String> = crate::policy_rules::insert_columns(insert, &schema)?
            .into_iter()
            .filter(|column| schema.index_of(column).is_ok())
            .collect();
        let pg_schema = table_ref
            .schema()
            .unwrap_or(lakesoul_metadata::PUBLIC_PG_SCHEMA);
        let table_bare = table_ref.table().to_string();
        crate::acl::require_table_insert(
            session_context,
            database,
            pg_schema,
            &table_bare,
            &columns,
        )
        .await?;
        reject_transaction(status, session_context, "INSERT")?;
        let table_info = provider.table_info();
        let (range, primary_keys) = split_partitions(&table_info.partitions);
        let mode = conflict_plan(insert, &primary_keys, &range)?;
        let statement = checked_statement(insert, &schema, session_context).await?;
        return target_from(TargetKind::LakeSoul(mode), insert, schema, statement);
    }

    if let Some(provider) = provider_any.downcast_ref::<FederationTableProvider>() {
        crate::acl::require_foreign_table_write(
            session_context,
            database,
            table_ref.table(),
        )
        .await?;
        reject_transaction_strict(status, "INSERT")?;
        if insert.returning.is_some() {
            return Err(feature_not_supported(
                "INSERT ... RETURNING is not supported on a foreign table".to_string(),
            ));
        }
        if insert.on.is_some() {
            return Err(feature_not_supported(
                "INSERT ... ON CONFLICT is not supported on a foreign table; \
                 configure the foreign table with \
                 OPTIONS (primary_key '...', on_conflict 'update'|'nothing')"
                    .to_string(),
            ));
        }
        let statement =
            checked_statement(insert, &provider.schema(), session_context).await?;
        return target_from(TargetKind::Foreign, insert, provider.schema(), statement);
    }

    if let Some(provider) = provider_any.downcast_ref::<ExternalFileTableProvider>() {
        crate::acl::require_foreign_table_write(
            session_context,
            database,
            table_ref.table(),
        )
        .await?;
        reject_transaction_strict(status, "INSERT")?;
        if insert.returning.is_some() {
            return Err(feature_not_supported(
                "INSERT ... RETURNING is not supported on an external file table"
                    .to_string(),
            ));
        }
        if insert.on.is_some() {
            return Err(feature_not_supported(
                "INSERT ... ON CONFLICT is not supported on an external file table; \
                 append-only inserts have no key conflict handling"
                    .to_string(),
            ));
        }
        let statement =
            checked_statement(insert, &provider.schema(), session_context).await?;
        return target_from(
            TargetKind::ExternalFile,
            insert,
            provider.schema(),
            statement,
        );
    }

    Err(feature_not_supported(format!(
        "relation \"{table_name}\" is not a LakeSoul or foreign table"
    )))
}

/// Rewrite literals whose PostgreSQL input syntax differs from the physical
/// Arrow type before DataFusion plans the statement:
///
/// * UUID text is canonicalized (UUID values are stored as UTF-8);
/// * money text is converted to a decimal literal;
/// * numeric literals above Decimal128's 38 digits are passed as text so the
///   target Decimal256 cast keeps every digit instead of going through a
///   narrower intermediate.
pub(crate) fn rewrite_target_literals(
    insert: &mut Insert,
    schema: &Schema,
) -> PgWireResult<()> {
    rewrite_on_conflict_literals(insert, schema);
    let Some(source) = insert.source.as_mut() else {
        return Ok(());
    };
    let targets: Vec<usize> = if insert.columns.is_empty() {
        (0..schema.fields().len()).collect()
    } else {
        insert
            .columns
            .iter()
            .map(|column| {
                let ident = column
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .ok_or_else(|| {
                        user_error(
                            UNDEFINED_COLUMN,
                            "invalid INSERT column name".to_string(),
                        )
                    })?;
                let name = crate::ddl::normalize_column_ident(ident)?;
                schema.index_of(&name).map_err(|_| {
                    user_error(
                        UNDEFINED_COLUMN,
                        format!("column \"{name}\" of relation does not exist"),
                    )
                })
            })
            .collect::<PgWireResult<Vec<_>>>()?
    };
    match source.body.as_mut() {
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (position, expression) in row.content.iter_mut().enumerate() {
                    if let Some(&index) = targets.get(position) {
                        rewrite_insert_value(expression, schema.field(index));
                    }
                }
            }
        }
        SetExpr::Select(select) => {
            for (position, item) in select.projection.iter_mut().enumerate() {
                let expression = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                if let Some(&index) = targets.get(position) {
                    rewrite_literal(expression, schema.field(index));
                }
            }
        }
        SetExpr::Query(query) => {
            rewrite_target_literals_in_body(query.body.as_mut(), &targets, schema);
        }
        _ => {}
    }
    Ok(())
}

/// Normalize the literals of `ON CONFLICT ... DO UPDATE SET` assignments the
/// same way the inserted source is normalized.
fn rewrite_on_conflict_literals(insert: &mut Insert, schema: &Schema) {
    let Some(OnInsert::OnConflict(conflict)) = &mut insert.on else {
        return;
    };
    let OnConflictAction::DoUpdate(update) = &mut conflict.action else {
        return;
    };
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            continue;
        };
        let Some(ident) = name.0.last().and_then(|part| part.as_ident()) else {
            continue;
        };
        let Ok(column) = crate::ddl::normalize_column_ident(ident) else {
            continue;
        };
        let Ok(index) = schema.index_of(&column) else {
            continue;
        };
        rewrite_insert_value(&mut assignment.value, schema.field(index));
    }
}

fn rewrite_target_literals_in_body(
    body: &mut SetExpr,
    targets: &[usize],
    schema: &Schema,
) {
    match body {
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (position, expression) in row.content.iter_mut().enumerate() {
                    if let Some(&index) = targets.get(position) {
                        rewrite_literal(expression, schema.field(index));
                    }
                }
            }
        }
        SetExpr::Select(select) => {
            for (position, item) in select.projection.iter_mut().enumerate() {
                let expression = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                if let Some(&index) = targets.get(position) {
                    rewrite_literal(expression, schema.field(index));
                }
            }
        }
        SetExpr::Query(query) => {
            rewrite_target_literals_in_body(query.body.as_mut(), targets, schema)
        }
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_target_literals_in_body(left, targets, schema);
            rewrite_target_literals_in_body(right, targets, schema);
        }
        _ => {}
    }
}

fn text_function(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(Ident::new(name)),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|e| FunctionArg::Unnamed(e.into()))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// Arrow casts to Utf8 do not implement PostgreSQL typmods. Keep the cast for
/// parameter inference, then truncate each occurrence before assignment.
fn character_cast(value: Expr, width: u64, fixed: bool, pad: Option<u64>) -> Expr {
    let number = |n: u64| Expr::value(Value::Number(n.to_string(), false));
    let value = text_function("left", vec![value, number(width)]);
    if let Some(limit) = pad {
        // rpad also truncates. Preserve excess characters for the assignment
        // check when the explicit cast is wider than the CHAR destination.
        let length = if width <= limit {
            number(limit)
        } else {
            let actual = text_function("character_length", vec![value.clone()]);
            text_function("greatest", vec![actual, number(limit)])
        };
        return text_function("rpad", vec![value, length]);
    } else if fixed {
        // Converting bpchar to varchar/text strips trailing ASCII spaces.
        return text_function(
            "rtrim",
            vec![value, Expr::value(Value::SingleQuotedString(" ".into()))],
        );
    }
    value
}

fn rewrite_insert_value(expression: &mut Expr, target: &Field) {
    rewrite_literal(expression, target);
    let target = match target.data_type() {
        DataType::List(element) => element.as_ref(),
        _ => target,
    };
    let pad = crate::pg_types::pg_typmod(target)
        .filter(|_| crate::pg_types::pg_type_name(target) == Some("bpchar"))
        .and_then(|m| u64::try_from(m - 4).ok());
    rewrite_character_casts(expression, pad);
}

/// Only duplicate repeatable inputs (binds and literals), never a function
/// call. Nested casts truncate inside out; padding belongs to the final field.
fn rewrite_character_casts(expression: &mut Expr, pad: Option<u64>) -> bool {
    let (inner, data_type) = match expression {
        Expr::Nested(inner) => return rewrite_character_casts(inner, pad),
        Expr::Value(_) => return true,
        Expr::Array(array) => {
            let mut repeatable = true;
            for item in &mut array.elem {
                repeatable &= rewrite_character_casts(item, pad);
            }
            return repeatable;
        }
        Expr::Cast {
            expr, data_type, ..
        } => (expr, data_type),
        _ => return false,
    };
    if !rewrite_character_casts(inner, None) {
        return false;
    }
    if let Some(width) = pg_insert_analysis::character_cast_width(data_type) {
        let (element, array) = match &*data_type {
            SqlDataType::Array(ArrayElemTypeDef::SquareBracket(element, _)) => {
                (element.as_ref(), true)
            }
            scalar => (scalar, false),
        };
        let fixed = matches!(element, SqlDataType::Char(_) | SqlDataType::Character(_));
        let cast = std::mem::replace(expression, Expr::value(Value::Null));
        *expression = if array {
            let name = Ident::new("item");
            let item = Expr::Identifier(name.clone());
            let lambda = Expr::Lambda(LambdaFunction {
                params: OneOrManyWithParens::One(LambdaFunctionParameter {
                    name,
                    data_type: None,
                }),
                body: Box::new(character_cast(item, width, fixed, pad)),
                syntax: LambdaSyntax::Arrow,
            });
            text_function("array_transform", vec![cast, lambda])
        } else {
            character_cast(cast, width, fixed, pad)
        };
    }
    true
}

pub(crate) fn rewrite_literal(expression: &mut Expr, target: &Field) {
    match expression {
        Expr::Nested(inner) => {
            rewrite_literal(inner, target);
            return;
        }
        // The literal under an explicit cast still needs the target column's
        // input syntax: `'$1.50'::money` and `1234...::numeric(40,2)` must not
        // go through a numeric intermediate.
        Expr::Cast { expr: inner, .. } => {
            rewrite_literal(inner, target);
            return;
        }
        _ => {}
    }
    if let DataType::List(element) = target.data_type() {
        if let Expr::Array(array) = expression {
            for item in &mut array.elem {
                rewrite_literal(item, element);
            }
        }
        return;
    }
    let kind = crate::pg_types::pg_type_name(target);
    match (&mut *expression, kind) {
        (Expr::Value(value), Some("uuid")) => {
            if let Value::SingleQuotedString(text) = &value.value
                && let Ok(uuid) = uuid::Uuid::parse_str(text.trim())
            {
                value.value = Value::SingleQuotedString(uuid.hyphenated().to_string());
            }
        }
        (Expr::Value(value), Some("money")) => {
            if let Value::SingleQuotedString(text) = &value.value
                && let Some(decimal) = normalize_money_text(text)
            {
                // A decimal text keeps every cent; a float literal would round.
                value.value = Value::SingleQuotedString(decimal);
            }
        }
        (Expr::Value(value), _)
            if matches!(target.data_type(), DataType::Decimal256(..)) =>
        {
            if let Value::Number(text, _) = &value.value
                && text.trim_start_matches(['-', '+']).replace('.', "").len() > 38
            {
                value.value = Value::SingleQuotedString(text.clone());
            }
        }
        _ => {}
    }
}

fn normalize_money_text(text: &str) -> Option<String> {
    let mut value = text.trim().to_string();
    let negative =
        value.starts_with('-') || (value.starts_with('(') && value.ends_with(')'));
    value = value
        .trim_start_matches(['-', '+'])
        .trim_matches('(')
        .trim_matches(')')
        .trim_start_matches('$')
        .replace(',', "");
    let (whole, fraction) = value.split_once('.').unwrap_or((value.as_str(), ""));
    let whole = if whole.is_empty() { "0" } else { whole };
    if !whole.chars().all(|c| c.is_ascii_digit())
        || !fraction.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let mut fraction = fraction.to_string();
    if fraction.len() > 2 {
        fraction.truncate(2);
    }
    while fraction.len() < 2 {
        fraction.push('0');
    }
    Some(format!(
        "{}{}.{}",
        if negative { "-" } else { "" },
        whole,
        fraction
    ))
}

/// PostgreSQL analyses an `INSERT` before planning it: the source must line
/// up with the target columns (`42601`), a no-list source shorter than the
/// table is completed with NULLs for the unlisted columns, and every exported
/// column is checked against the assignment cast matrix (`42804`/`22P02`).
/// The rules live in [`pg_insert_analysis`] so the `ON CONFLICT DO UPDATE`
/// planner cannot drift from the plain `INSERT` contract. This returns the
/// statement to plan (with a possibly padded source).
async fn checked_statement(
    insert: &Insert,
    schema: &SchemaRef,
    session_context: &SessionContext,
) -> PgWireResult<Insert> {
    let mut statement = insert.clone();
    statement.on = None;
    statement.returning = None;
    rewrite_target_literals(&mut statement, schema.as_ref())?;
    // pgvector text literals need a separate rewrite before insert analysis:
    // DataFusion has no Utf8 -> FixedSizeList cast.
    rewrite_vector_literals(&mut statement, schema.as_ref())?;
    let analysis =
        pg_insert_analysis::analyse(&statement, schema.as_ref(), session_context)
            .await
            .map_err(insert_analysis_error)?;
    pg_insert_analysis::pad_insert_source(&mut statement, &analysis);
    Ok(statement)
}

/// Rewrite pgvector string literals in `INSERT ... VALUES` into float arrays.
fn rewrite_vector_literals(insert: &mut Insert, schema: &Schema) -> PgWireResult<()> {
    let targets: Vec<usize> = if insert.columns.is_empty() {
        (0..schema.fields().len()).collect()
    } else {
        insert
            .columns
            .iter()
            .map(|column| {
                let Some(ident) = column.0.last().and_then(|part| part.as_ident()) else {
                    return Ok(usize::MAX);
                };
                let name = normalize_column_ident(ident)?;
                Ok(schema.index_of(&name).unwrap_or(usize::MAX))
            })
            .collect::<PgWireResult<Vec<_>>>()?
    };
    let Some(source) = insert.source.as_deref_mut() else {
        return Ok(());
    };
    let SetExpr::Values(values) = source.body.as_mut() else {
        return Ok(());
    };
    for row in &mut values.rows {
        for (position, value) in row.content.iter_mut().enumerate() {
            let Some(target_index) = targets.get(position).copied() else {
                continue;
            };
            if target_index == usize::MAX {
                continue;
            }
            let field = schema.field(target_index);
            if !is_vector_column(field.data_type()) {
                continue;
            }
            if let Some(array) = vector_array_literal(value) {
                *value = array;
            }
        }
    }
    Ok(())
}

fn is_vector_column(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::FixedSizeList(inner, _) | DataType::List(inner)
            if matches!(
                inner.data_type(),
                DataType::Float16 | DataType::Float32 | DataType::Float64
            )
    )
}

fn vector_array_literal(expr: &Expr) -> Option<Expr> {
    let text = match expr {
        Expr::Value(literal) => match &literal.value {
            Value::SingleQuotedString(text) => Some(text.as_str()),
            _ => None,
        },
        Expr::Cast {
            expr, data_type, ..
        } if is_vector_type(data_type) => match expr.as_ref() {
            Expr::Value(literal) => match &literal.value {
                Value::SingleQuotedString(text) => Some(text.as_str()),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }?;
    let values = parse_vector_text(text)?;
    Some(Expr::Array(Array {
        elem: values.iter().map(|value| float_literal(*value)).collect(),
        named: true,
    }))
}

fn float_literal(value: f32) -> Expr {
    // `Debug` keeps a decimal point (`1.0`), so the literal plans as a float
    // rather than an integer.
    let rendered = format!("{value:?}");
    let (negative, digits) = match rendered.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, rendered.as_str()),
    };
    let number = Expr::value(Value::Number(digits.to_string(), false));
    if negative {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(number),
        }
    } else {
        number
    }
}

fn insert_analysis_error(error: pg_insert_analysis::InsertAnalysisError) -> PgWireError {
    user_error(error.sqlstate, error.to_string())
}

/// `ON CONFLICT` mapped onto LakeSoul's write modes.
///
/// `DO UPDATE` is handled by [`prepare_upsert`]; this path only sees a plain
/// `INSERT` and `ON CONFLICT DO NOTHING`.
fn conflict_plan(
    insert: &Insert,
    primary_keys: &[String],
    range: &[String],
) -> PgWireResult<ConflictMode> {
    let Some(OnInsert::OnConflict(conflict)) = &insert.on else {
        return Ok(ConflictMode::Reject);
    };
    // LakeSoul keys are partition-local: a range-partitioned table has one
    // unique key per partition, which a PostgreSQL conflict target cannot
    // express.
    if !range.is_empty() {
        return Err(feature_not_supported(
            "ON CONFLICT is not supported on a range-partitioned LakeSoul \
             table: LakeSoul unique keys are partition-local"
                .to_string(),
        ));
    }
    let primary_keys = primary_keys
        .iter()
        .map(|column| column.to_lowercase())
        .collect::<BTreeSet<_>>();
    if primary_keys.is_empty() {
        return Err(user_error(
            NO_UNIQUE_CONSTRAINT,
            format!(
                "there is no unique or exclusion constraint matching the \
                 ON CONFLICT specification on table \"{}\"",
                table_name(insert)
            ),
        ));
    }
    match &conflict.conflict_target {
        None => {}
        Some(ConflictTarget::Columns(columns)) => {
            let mut target = BTreeSet::new();
            for column in columns {
                target.insert(normalize_column_ident(column)?);
            }
            if target != primary_keys {
                return Err(feature_not_supported(format!(
                    "ON CONFLICT must name the table's primary key columns: \
                     LakeSoul keys on {}",
                    primary_keys.iter().cloned().collect::<Vec<_>>().join(", ")
                )));
            }
        }
        Some(ConflictTarget::OnConstraint(name)) => {
            return Err(feature_not_supported(format!(
                "ON CONFLICT ON CONSTRAINT {name} is not supported: LakeSoul \
                 has no named unique constraints"
            )));
        }
    }

    match &conflict.action {
        OnConflictAction::DoNothing => Ok(ConflictMode::Skip),
        OnConflictAction::DoUpdate(_) => Err(internal(
            "ON CONFLICT DO UPDATE must be planned by the upsert path",
        )),
    }
}

/// Whether a VALUES expression can be evaluated a second time for RETURNING
/// without changing its value. Only literals, parameters and casts/negations
/// of them qualify; functions such as `now()` and subqueries do not.
fn returning_safe_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) | Expr::TypedString(_) => true,
        Expr::Nested(inner) => returning_safe_expr(inner),
        Expr::Cast { expr, .. } => returning_safe_expr(expr),
        Expr::UnaryOp { expr, .. } => returning_safe_expr(expr),
        // The bytea literal rewrite turns `'\x..'::bytea` into
        // `decode('..', 'hex')` before the INSERT reaches this analysis. It is
        // deterministic, unlike a general function call.
        Expr::Function(function) => {
            function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .is_some_and(|ident| ident.value.eq_ignore_ascii_case("decode"))
                && function_args(&function.args)
                    .is_some_and(|args| args.iter().all(|arg| returning_safe_expr(arg)))
        }
        _ => false,
    }
}

fn function_args(args: &FunctionArguments) -> Option<Vec<&Expr>> {
    let FunctionArguments::List(list) = args else {
        return None;
    };
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect()
}

/// Refuse the clauses LakeSoul cannot honour, with a stable `0A000` instead
/// of the planner's internal error.
fn reject_unsupported(insert: &Insert) -> PgWireResult<()> {
    if insert.returning.is_some() {
        if insert.on.is_some() {
            // Reachable for the JSON-batch shape, which plans its own
            // source instead of the statement hook's conflict dispatch.
            return Err(feature_not_supported(
                "INSERT ... RETURNING with ON CONFLICT is not supported for \
                 this source"
                    .to_string(),
            ));
        }
        let Some(source) = insert.source.as_deref() else {
            return Err(feature_not_supported(
                "INSERT ... RETURNING needs a source".to_string(),
            ));
        };
        // RETURNING evaluates the source a second time. `VALUES` rows are
        // limited to literals and parameters here; every source is also
        // checked on its plan in `plan_target`, which refuses one that reads
        // a table or calls a non-immutable function.
        if let SetExpr::Values(values) = source.body.as_ref() {
            for row in &values.rows {
                for expr in &row.content {
                    if !returning_safe_expr(expr) {
                        return Err(feature_not_supported(
                            "INSERT ... RETURNING requires literal or parameter \
                             VALUES; volatile expressions are not supported yet"
                                .to_string(),
                        ));
                    }
                }
            }
        }
    }
    for (present, clause) in [
        (insert.overwrite, "INSERT OVERWRITE"),
        (insert.table_alias.is_some(), "a table alias"),
        (insert.ignore, "INSERT IGNORE"),
        (insert.replace_into, "REPLACE INTO"),
        (insert.partitioned.is_some(), "a PARTITION clause"),
        (!insert.after_columns.is_empty(), "POST-PARTITION columns"),
        (!insert.assignments.is_empty(), "INSERT ... SET"),
        (insert.settings.is_some(), "a SETTINGS clause"),
        (insert.format_clause.is_some(), "a FORMAT clause"),
        (insert.output.is_some(), "an OUTPUT clause"),
        (insert.priority.is_some(), "a PRIORITY clause"),
        (insert.insert_alias.is_some(), "INSERT aliases"),
        (!insert.optimizer_hints.is_empty(), "optimizer hints"),
        (
            insert.multi_table_insert_type.is_some()
                || !insert.multi_table_into_clauses.is_empty()
                || !insert.multi_table_when_clauses.is_empty()
                || insert.multi_table_else_clause.is_some(),
            "a multi-table INSERT",
        ),
    ] {
        if present {
            return Err(feature_not_supported(format!(
                "INSERT with {clause} is not supported"
            )));
        }
    }
    match insert.table {
        TableObject::TableName(_) => {}
        _ => {
            return Err(feature_not_supported(
                "INSERT into a table function or subquery is not supported".to_string(),
            ));
        }
    }
    if insert.source.is_none() {
        return Err(feature_not_supported(
            "INSERT without a source is not supported".to_string(),
        ));
    }
    if insert.or.is_some() {
        return Err(feature_not_supported(
            "INSERT OR REPLACE/IGNORE is not SQL; use ON CONFLICT".to_string(),
        ));
    }
    if let Some(OnInsert::DuplicateKeyUpdate(_)) = &insert.on {
        return Err(feature_not_supported(
            "INSERT ... ON DUPLICATE KEY UPDATE is not supported".to_string(),
        ));
    }
    Ok(())
}

/// Refuses a write whose metadata cannot be rolled back inside a block.
///
/// A write whose metadata *is* staged is allowed when the block's sink is
/// installed: it records its files in the block instead of publishing them.
pub(crate) fn reject_transaction(
    status: TransactionStatus,
    session_context: &SessionContext,
    verb: &str,
) -> PgWireResult<()> {
    if status == TransactionStatus::Idle
        || lakesoul_datafusion::write_mode::LakeSoulDeferredCommit::from_context(
            session_context,
        )
        .is_some()
    {
        return Ok(());
    }
    Err(feature_not_supported(format!(
        "{verb} is not supported inside a transaction block: LakeSoul commits \
         every statement immediately and cannot roll it back"
    )))
}

/// Refuses a write inside a block unconditionally.
///
/// Used by paths whose metadata is not staged in the block (IVM, subscriptions):
/// allowing them would publish inside a block that may still roll back.
pub(crate) fn reject_transaction_strict(
    status: TransactionStatus,
    verb: &str,
) -> PgWireResult<()> {
    if status == TransactionStatus::Idle {
        return Ok(());
    }
    Err(feature_not_supported(format!(
        "{verb} is not supported inside a transaction block: LakeSoul commits \
         every statement immediately and cannot roll it back"
    )))
}

fn table_name(insert: &Insert) -> String {
    match &insert.table {
        TableObject::TableName(name) => name.to_string(),
        _ => String::new(),
    }
}

/// The table reference PostgreSQL's catalog resolves, and the name a client
/// wrote (for messages).
/// Check that a write target's schema is visible before resolving its table.
/// A catalog miss is PostgreSQL `3F000`, not `42P01` for the relation.
pub(crate) fn ensure_target_schema(
    session_context: &SessionContext,
    database: &str,
    table_ref: &datafusion::common::TableReference,
) -> PgWireResult<()> {
    if let Some(schema) = table_ref.schema() {
        crate::ddl::schema_for(session_context, database, schema)?;
    }
    Ok(())
}

pub(crate) fn target_reference(
    table: &TableObject,
    database: &str,
) -> PgWireResult<(datafusion::common::TableReference, String)> {
    let TableObject::TableName(name) = table else {
        return Err(feature_not_supported(
            "a write target that is not a table is not supported".to_string(),
        ));
    };
    let written = name.to_string();
    let mut parts = Vec::new();
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(ident) => parts.push(normalize_ident(ident)?),
            other => {
                return Err(feature_not_supported(format!(
                    "object name part {other} in INSERT"
                )));
            }
        }
    }
    use datafusion::common::TableReference;
    match parts.as_slice() {
        [table] => {
            crate::ddl::validate_relation_name(table)?;
            Ok((TableReference::bare(table.clone()), written))
        }
        [schema, table] => {
            if schema != crate::temp_table::TEMP_SCHEMA {
                crate::ddl::validate_schema_name(schema)?;
            }
            crate::ddl::validate_relation_name(table)?;
            Ok((
                TableReference::partial(schema.clone(), table.clone()),
                written,
            ))
        }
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
            if schema != crate::temp_table::TEMP_SCHEMA {
                crate::ddl::validate_schema_name(schema)?;
            }
            crate::ddl::validate_relation_name(table)?;
            Ok((
                TableReference::full(database, schema.clone(), table.clone()),
                written,
            ))
        }
        _ => Err(feature_not_supported(format!(
            "object name {written} has too many parts"
        ))),
    }
}

/// `partitions` is `range1,range2;pk1,pk2`.
pub(crate) fn split_partitions(partitions: &str) -> (Vec<String>, Vec<String>) {
    let (range, primary_keys) = match partitions.split_once(';') {
        Some((range, primary_keys)) => (range, primary_keys),
        None => ("", partitions),
    };
    let split = |values: &str| {
        values
            .split(',')
            .map(|value| value.trim().to_lowercase())
            .filter(|value| !value.is_empty())
            .collect::<Vec<_>>()
    };
    (split(range), split(primary_keys))
}

/// Plan the checked statement: `ON CONFLICT` is already dropped and `DO
/// UPDATE` already rewritten to a replace.
/// Plan a rewritten INSERT through the same ACL/status/type checks the wire
/// path uses, without the ON CONFLICT / RETURNING rewriting (the JSON fast
/// path already produced a plain VALUES statement).
pub(crate) async fn plan_checked(
    insert: &Insert,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
) -> PgWireResult<LogicalPlan> {
    let target = prepare(insert, session_context, status, database).await?;
    if target.returning.is_some() {
        returning_plan(&target, session_context).await
    } else {
        plan_target(&target, session_context).await
    }
}

async fn plan_target(
    target: &Target,
    session_context: &SessionContext,
) -> PgWireResult<LogicalPlan> {
    // The namespace is resolved by the catalog while planning, so the
    // statement's own spelling is kept.
    let plan = session_context
        .state()
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Insert(
            target.statement.clone(),
        ))))
        .await
        .and_then(lakesoul_datafusion::pg_plan::cast_values_to_declared_types)
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    // RETURNING evaluates the source a second time, before the write and
    // without a fixed snapshot, so it must produce the rows the write will.
    if target.returning.is_some()
        && let LogicalPlan::Dml(dml) = &plan
        && let Some(source) =
            lakesoul_datafusion::pg_plan::unrepeatable_returning_source(&dml.input)
    {
        return Err(feature_not_supported(format!(
            "INSERT ... RETURNING with {source} is not supported"
        )));
    }
    Ok(plan)
}

fn write_mode(session_context: &SessionContext) -> PgWireResult<Arc<LakeSoulWriteMode>> {
    session_context
        .state()
        .config()
        .get_extension::<LakeSoulWriteMode>()
        .ok_or_else(|| internal("the session has no LakeSoul write mode"))
}

/// The write targets LakeSoul exposes, classified by how a transaction block
/// treats them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteTargetKind {
    LakeSoul,
    Foreign,
    ExternalFile,
}

/// Classify a write target and refuse it when the session's transaction state
/// cannot hold it.
///
/// `COPY` and `INSERT` share this policy: a LakeSoul write is staged in a
/// block, while a foreign or external-file write commits remotely and is
/// refused there.
pub(crate) fn check_write_target(
    provider: &dyn TableProvider,
    status: TransactionStatus,
    session_context: &SessionContext,
    verb: &str,
    table_name: &str,
) -> PgWireResult<WriteTargetKind> {
    let any: &dyn std::any::Any = provider;
    if any.downcast_ref::<LakeSoulTableProvider>().is_some() {
        reject_transaction(status, session_context, verb)?;
        Ok(WriteTargetKind::LakeSoul)
    } else if any.downcast_ref::<FederationTableProvider>().is_some() {
        reject_transaction_strict(status, verb)?;
        Ok(WriteTargetKind::Foreign)
    } else if any.downcast_ref::<ExternalFileTableProvider>().is_some() {
        reject_transaction_strict(status, verb)?;
        Ok(WriteTargetKind::ExternalFile)
    } else {
        Err(feature_not_supported(format!(
            "relation \"{table_name}\" is not a LakeSoul or foreign table"
        )))
    }
}

/// Writes the rows a `COPY ... FROM STDIN` decoded as one statement.
///
/// The source is a streaming table backed by the COPY decoder: the write plan
/// reads batches as they arrive, so a large COPY does not have to be held in
/// memory before the write starts. The plan is the one
/// `INSERT INTO <table> (<columns>) SELECT ...` would build: a projection puts
/// the copied columns back into table order, fills the columns the COPY list
/// omitted with their defaults (NULL when there is none), and casts each value
/// to the target type. Building the `Dml` node directly avoids registering a
/// staging relation in the connection's catalog, which RBAC would hide from the
/// planner. The commit still happens once, after the source stream ends.
///
/// `table_id` is the table the COPY started on. The name is looked up again
/// here, so a table that was dropped and recreated in between is refused with
/// `42P01` instead of receiving the rows.
pub(crate) async fn execute_copy_write(
    table: &datafusion::sql::sqlparser::ast::ObjectName,
    table_id: Option<&str>,
    columns: &[String],
    source: Arc<dyn TableProvider>,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
) -> PgWireResult<usize> {
    let (table_ref, table_name) =
        target_reference(&TableObject::TableName(table.clone()), database)?;
    ensure_target_schema(session_context, database, &table_ref)?;
    let provider = session_context
        .table_provider(table_ref.clone())
        .await
        .map_err(|error| {
            user_error(
                UNDEFINED_TABLE,
                format!("relation \"{table_name}\" does not exist: {error}"),
            )
        })?;
    if provider_table_id(provider.as_ref()).as_deref() != table_id {
        return Err(user_error(
            UNDEFINED_TABLE,
            format!("relation \"{table_name}\" was dropped and recreated during COPY"),
        ));
    }
    let kind = check_write_target(
        provider.as_ref(),
        status,
        session_context,
        "COPY",
        &table_name,
    )?;
    if kind == WriteTargetKind::LakeSoul {
        write_mode(session_context)?.set(ConflictMode::Reject);
    }
    let table_schema = provider.schema();
    // The source schema is the COPY column list in the client's order; a
    // source position maps to the table column it fills.
    let mut source_fields = Vec::with_capacity(table_schema.fields().len());
    let mut supplied = Vec::with_capacity(table_schema.fields().len());
    if columns.is_empty() {
        for (index, field) in table_schema.fields().iter().enumerate() {
            source_fields.push(Field::new(field.name(), field.data_type().clone(), true));
            supplied.push(index);
        }
    } else {
        for column in columns {
            let index = table_schema.index_of(column).map_err(|_| {
                user_error(
                    UNDEFINED_COLUMN,
                    format!(
                        "column \"{column}\" of relation \"{table_name}\" does not exist"
                    ),
                )
            })?;
            let field = table_schema.field(index);
            source_fields.push(Field::new(field.name(), field.data_type().clone(), true));
            supplied.push(index);
        }
    }
    let source_schema = Arc::new(Schema::new(source_fields));
    let source_plan = LogicalPlanBuilder::scan(
        "__lakesoul_copy_source",
        Arc::new(DefaultTableSource::new(source)),
        None,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?
    .build()
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let table_source: Arc<dyn TableSource> =
        Arc::new(DefaultTableSource::new(Arc::clone(&provider)));
    let mut projections = Vec::with_capacity(table_schema.fields().len());
    for (index, field) in table_schema.fields().iter().enumerate() {
        let expression = match supplied.iter().position(|column| *column == index) {
            Some(position) => col(source_schema.field(position).name())
                .cast_to(field.data_type(), source_plan.schema()),
            None => table_source
                .get_column_default(field.name())
                .cloned()
                .unwrap_or_else(|| {
                    datafusion::logical_expr::Expr::Literal(ScalarValue::Null, None)
                })
                .cast_to(field.data_type(), &DFSchema::empty()),
        }
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
        projections.push(expression.alias(field.name()));
    }
    let projected = LogicalPlanBuilder::from(source_plan)
        .project(projections)
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?
        .build()
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let plan = LogicalPlanBuilder::insert_into(
        projected,
        table_ref,
        table_source,
        InsertOp::Append,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?
    .build()
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let plan = {
        let any: &dyn std::any::Any = provider.as_ref();
        match any.downcast_ref::<LakeSoulTableProvider>() {
            Some(lakesoul) => {
                let columns: Vec<String> = supplied
                    .iter()
                    .map(|index| table_schema.field(*index).name().clone())
                    .collect();
                crate::policy_rules::guard_insert_columns(
                    session_context,
                    database,
                    &table_name,
                    lakesoul,
                    &columns,
                    plan,
                )?
            }
            None => plan,
        }
    };
    // The COPY source is a process-local channel and has no wire form. Plan
    // and execute this DML on the coordinator even when the connection has
    // workers; otherwise the distributed planner sends a worker a stage whose
    // channel source it cannot decode. Reads after the load still distribute
    // normally.
    let local_state = lakesoul_datafusion::distributed::planner::coordinator_only_state(
        &session_context.state(),
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let local_context = SessionContext::new_with_state(local_state);
    let dataframe = local_context
        .execute_logical_plan(plan)
        .await
        .map_err(write_error)?;
    let batches = dataframe.collect().await.map_err(write_error)?;
    rows_affected(&batches)
}

pub(crate) async fn run(
    insert: &Insert,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
    format: &Format,
) -> PgWireResult<Response> {
    let (rows, tag, returning) =
        execute_write(insert, session_context, status, database, format).await?;
    match returning {
        Some((fields, batches)) => returning_response(fields, batches, rows),
        None => Ok(Response::Execution(tag.with_rows(rows))),
    }
}

/// Runs one `INSERT` for a detached job, outside a client connection.
///
/// The write is the same one the wire path performs, including its single
/// commit; the caller gets the row count and the command tag instead of a
/// pgwire response.
pub(crate) async fn run_for_job(
    insert: &Insert,
    session_context: &SessionContext,
    database: &str,
) -> PgWireResult<(usize, String)> {
    if insert.returning.is_some() {
        return Err(feature_not_supported(
            "INSERT ... RETURNING is not supported for background jobs".to_string(),
        ));
    }
    if is_do_update(insert) {
        let planned = prepare_upsert(
            insert,
            session_context,
            database,
            UpsertSnapshotMode::Capture,
        )
        .await?;
        let (rows, tag) = execute_upsert_plan(&planned, None, session_context).await?;
        return Ok((rows, CommandComplete::from(tag).tag));
    }
    let (rows, tag, _returning) = execute_write(
        insert,
        session_context,
        TransactionStatus::Idle,
        database,
        &Format::UnifiedText,
    )
    .await?;
    let tag = CommandComplete::from(tag.with_rows(rows)).tag;
    Ok((rows, tag))
}

pub(crate) type ReturnedRows = (Arc<Vec<FieldInfo>>, Vec<RecordBatch>);

async fn execute_write(
    insert: &Insert,
    session_context: &SessionContext,
    status: TransactionStatus,
    database: &str,
    format: &Format,
) -> PgWireResult<(usize, Tag, Option<ReturnedRows>)> {
    let target = prepare(insert, session_context, status, database).await?;
    let write_plan = plan_target(&target, session_context).await?;
    let write_plan =
        crate::policy_rules::guard_insert(session_context, database, insert, write_plan)
            .await?;
    // Evaluate RETURNING before the write so a failing returning expression
    // cannot leave a committed insert without its response rows.
    let returning =
        execute_returning(&target, &write_plan, database, format, session_context)
            .await?;
    if let TargetKind::LakeSoul(mode) = target.kind {
        write_mode(session_context)?.set(mode);
    }
    let (rows, tag) = execute_insert_plan(write_plan, session_context).await?;
    Ok((rows, tag, returning))
}

/// Apply the literal length rules to bound values, now that they are known.
fn check_bound_values(
    insert: &Insert,
    plan: &LogicalPlan,
    params: &ParamValues,
) -> PgWireResult<()> {
    let LogicalPlan::Dml(dml) = plan else {
        return Err(internal("the INSERT plan is not a DML node"));
    };
    pg_insert_analysis::check_bound_values(insert, &dml.target.schema(), params)
        .map_err(insert_analysis_error)
}

fn bind_insert(plan: LogicalPlan, params: &ParamValues) -> PgWireResult<LogicalPlan> {
    let plan = plan
        .replace_params_with_values(params)
        .map_err(write_error)?;
    let LogicalPlan::Dml(mut dml) = plan else {
        return Err(internal("the INSERT plan is not a DML node"));
    };

    // Binding can re-infer VALUES types from the wire values. Reapply the
    // target assignments after binding, when those types are known. The SQL
    // planner has already ordered the DML input columns by target position.
    let target = dml.target.schema();
    let source = dml.input.schema();
    if source
        .fields()
        .iter()
        .zip(target.fields())
        .all(|(input, output)| input.data_type() == output.data_type())
    {
        return Ok(LogicalPlan::Dml(dml));
    }

    let assignments = source
        .iter()
        .zip(target.fields())
        .map(|(input, output)| {
            let column = DfExpr::Column(Column::from(input));
            if input.1.data_type() == output.data_type() {
                Ok(column)
            } else {
                Ok(column
                    .cast_to(output.data_type(), source)?
                    .alias(output.name()))
            }
        })
        .collect::<datafusion::common::Result<Vec<_>>>()
        .map_err(write_error)?;
    dml.input = Arc::new(LogicalPlan::Projection(
        Projection::try_new(assignments, dml.input).map_err(write_error)?,
    ));
    Ok(LogicalPlan::Dml(dml))
}

async fn execute_insert_plan(
    plan: LogicalPlan,
    session_context: &SessionContext,
) -> PgWireResult<(usize, Tag)> {
    let dataframe = session_context
        .execute_logical_plan(plan)
        .await
        .map_err(write_error)?;
    let batches = dataframe.collect().await.map_err(write_error)?;
    Ok((rows_affected(&batches)?, Tag::new("INSERT").with_oid(0)))
}

async fn returning_plan(
    target: &Target,
    session_context: &SessionContext,
) -> PgWireResult<LogicalPlan> {
    let write_plan = plan_target(target, session_context).await?;
    let Some(spec) = &target.returning else {
        return Err(internal("RETURNING plan requested without a projection"));
    };
    let projection = returning_projection(&write_plan, spec)?;
    carry_parameter_types(&write_plan, projection)
}

/// The wire schema of a `RETURNING` result: the target table fields, renamed
/// to the statement's output names.
pub(crate) fn returning_schema_from(
    target_schema: &SchemaRef,
    spec: &ReturningSpec,
) -> PgWireResult<SchemaRef> {
    let mut fields = Vec::with_capacity(spec.columns.len());
    for column in &spec.columns {
        let field = target_schema
            .fields()
            .get(column.target_index)
            .ok_or_else(|| internal("RETURNING target is outside the table schema"))?;
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(column.output_name.as_str()),
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Projects the RETURNING columns from the DML input plan.
///
/// The insert planner has already reordered and cast the source to the target
/// schema at this point, so this projection inherits the same parameter types
/// as the write. It also returns the values the write consumes instead of
/// evaluating the source expressions a second time.
fn returning_projection(
    write_plan: &LogicalPlan,
    spec: &ReturningSpec,
) -> PgWireResult<LogicalPlan> {
    let LogicalPlan::Dml(dml) = write_plan else {
        return Err(internal("the INSERT plan is not a DML node"));
    };
    returning_projection_from(dml.input.as_ref(), &dml.target.schema(), spec)
}

/// Builds the RETURNING projection over any plan that already holds the
/// target's columns in table order. `UPDATE` passes the planner's full-row
/// projection; `INSERT` passes its DML input.
pub(crate) fn returning_projection_from(
    input: &LogicalPlan,
    target_schema: &SchemaRef,
    spec: &ReturningSpec,
) -> PgWireResult<LogicalPlan> {
    let input_schema = input.schema();

    let mut projections = Vec::with_capacity(spec.columns.len());
    let mut fields = Vec::with_capacity(spec.columns.len());
    for column in &spec.columns {
        let input_field =
            input_schema
                .fields()
                .get(column.target_index)
                .ok_or_else(|| {
                    internal("RETURNING target is outside the INSERT input schema")
                })?;
        let target_field = target_schema
            .fields()
            .get(column.target_index)
            .ok_or_else(|| internal("RETURNING target is outside the table schema"))?;
        // The table schema is the source of truth for the result type and its
        // metadata: JSON columns must keep `arrow.json` / `pg.json` so the
        // wire layer reports jsonb instead of falling back to text.
        let output_field = Arc::new(
            target_field
                .as_ref()
                .clone()
                .with_name(column.output_name.as_str()),
        );
        let expression = col(input_field.name());
        // The wire field is declared from the target column, so the projected
        // array must have exactly that type. A JSON-batch VALUES literal (or
        // any source cast DataFusion kept narrower) otherwise emits Int32
        // bytes under an Int8 field and the client cannot decode them.
        let expression = if input_field.data_type() != target_field.data_type() {
            expression
                .cast_to(target_field.data_type(), input_schema)
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?
        } else {
            expression
        };
        projections.push(expression.alias(column.output_name.as_str()));
        fields.push((None, output_field));
    }
    let output_schema = Arc::new(
        DFSchema::new_with_metadata(
            fields,
            datafusion::arrow::datatypes::Metadata::default(),
        )
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?,
    );
    let projection = Projection::try_new_with_schema(
        projections,
        Arc::new(input.clone()),
        output_schema,
    )
    .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    Ok(LogicalPlan::Projection(projection))
}

/// The result format of the current extended-protocol portal; simple queries
/// use text format.
pub(crate) fn current_result_format(client: &(impl ClientInfo + ?Sized)) -> Format {
    client
        .session_extensions()
        .get::<ResultFormatCell>()
        .map(|cell| cell.0.lock().clone())
        .unwrap_or_default()
}

async fn execute_returning(
    target: &Target,
    write_plan: &LogicalPlan,
    database: &str,
    format: &Format,
    session_context: &SessionContext,
) -> PgWireResult<Option<ReturnedRows>> {
    let Some(spec) = &target.returning else {
        return Ok(None);
    };
    let LogicalPlan::Dml(dml) = write_plan else {
        return Err(internal("the INSERT plan is not a DML node"));
    };
    let (table_ref, _) = target_reference(&target.statement.table, database)?;
    let pg_schema = table_ref
        .schema()
        .unwrap_or(lakesoul_metadata::PUBLIC_PG_SCHEMA);
    let target_schema = dml.target.schema();
    let input = crate::policy_rules::guard_returning(
        session_context,
        database,
        pg_schema,
        table_ref.table(),
        &target_schema,
        spec,
        dml.input.as_ref().clone(),
    )?;
    returning_rows_from(&input, &target_schema, spec, None, format, session_context)
        .await
        .map(Some)
}

/// Evaluate a RETURNING projection and encode its wire fields and batches.
pub(crate) async fn returning_rows_from(
    input: &LogicalPlan,
    target_schema: &SchemaRef,
    spec: &ReturningSpec,
    params: Option<&ParamValues>,
    format: &Format,
    session_context: &SessionContext,
) -> PgWireResult<ReturnedRows> {
    let plan = returning_projection_from(input, target_schema, spec)?;
    let plan = match params {
        Some(params) => plan
            .replace_params_with_values(params)
            .map_err(write_error)?,
        None => plan,
    };
    // RowDescription at Execute must be the schema Describe advertised at
    // Parse. The optimizer may rebuild the projection's fields (and drop
    // logical-type metadata), so build the wire schema from the target table
    // schema instead of the optimized dataframe schema.
    let schema = returning_schema_from(target_schema, spec)?;
    // RETURNING runs before the write and evaluates the same expressions, so
    // a runtime failure here must carry the SQLSTATE the write would report.
    let dataframe = session_context
        .execute_logical_plan(plan)
        .await
        .map_err(write_error)?;
    let fields = Arc::new(arrow_schema_to_pg_fields(&schema, format, None)?);
    let batches = dataframe.collect().await.map_err(write_error)?;
    Ok((fields, batches))
}

fn returning_response(
    fields: Arc<Vec<FieldInfo>>,
    batches: Vec<RecordBatch>,
    affected: usize,
) -> PgWireResult<Response> {
    returning_response_tagged(fields, batches, format!("INSERT 0 {affected}"))
}

pub(crate) fn returning_response_tagged(
    fields: Arc<Vec<FieldInfo>>,
    batches: Vec<RecordBatch>,
    tag: String,
) -> PgWireResult<Response> {
    let rows = batches
        .into_iter()
        .flat_map(|batch| {
            encode_recordbatch(Arc::clone(&fields), batch).collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let mut response = QueryResponse::new(fields, stream::iter(rows));
    response.set_command_tag(&tag);
    Ok(Response::Query(response))
}

/// Copy inferred parameter types from the write plan onto a `RETURNING`
/// projection plan.
///
/// Describe reports parameter types from the plan the hook returns. A
/// RETURNING projection reads the write's already-cast columns, so an
/// untyped `$1` inside `INSERT ... SELECT` or `UPDATE ... SET` would no
/// longer be visible to DataFusion's inference; the client would see
/// `unknown` and fail to bind. The write plan still knows the type, so stamp
/// it onto the placeholder expression in the projection plan.
pub(crate) fn carry_parameter_types(
    write_plan: &LogicalPlan,
    plan: LogicalPlan,
) -> PgWireResult<LogicalPlan> {
    let inferred = write_plan
        .get_parameter_types()
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    if inferred.values().all(Option::is_none) {
        return Ok(plan);
    }
    plan.transform_up(|node| {
        node.map_expressions(|expr| {
            expr.transform_up(|item| match item {
                DfExpr::Placeholder(mut placeholder) if placeholder.field.is_none() => {
                    if let Some(Some(data_type)) = inferred.get(&placeholder.id) {
                        placeholder.field = Some(Arc::new(Field::new(
                            placeholder.id.clone(),
                            data_type.clone(),
                            true,
                        )));
                        Ok(Transformed::yes(DfExpr::Placeholder(placeholder)))
                    } else {
                        Ok(Transformed::no(DfExpr::Placeholder(placeholder)))
                    }
                }
                item => Ok(Transformed::no(item)),
            })
        })
    })
    .map(|transformed| transformed.data)
    .map_err(|error| PgWireError::ApiError(Box::new(error)))
}

/// The sink reports the written row count in its single `count` batch.
pub(crate) fn rows_affected(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> PgWireResult<usize> {
    let mut rows = 0usize;
    for batch in batches {
        let Some(column) = batch.column_by_name("count") else {
            continue;
        };
        let values = column
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .ok_or_else(|| internal("the INSERT row count has an unexpected type"))?;
        rows += values
            .values()
            .iter()
            .map(|value| *value as usize)
            .sum::<usize>();
    }
    Ok(rows)
}

/// Map a write's failure to its PostgreSQL SQLSTATE: a write violation, a
/// commit conflict, or a runtime value failure (`22003` out of range, `22P02`
/// invalid text, `22012` division by zero, the same classification the sink
/// reports from a worker). It serves every plan of a write, including the
/// `RETURNING` evaluation that runs before it and repeats its `SET` and
/// `WHERE` expressions, and `VALUES` rows evaluated while the plan is built.
/// Other errors keep the server's generic internal error, like every other
/// DataFusion failure.
pub(crate) fn write_error(error: DataFusionError) -> PgWireError {
    use lakesoul_metadata::LakeSoulMetaDataError;

    match classify_error(&error, |cause| {
        if let Some(violation) = cause.downcast_ref::<WriteViolation>() {
            return Some(sqlstate_error(
                &SqlState::from_code(violation.sqlstate()),
                violation.to_string(),
            ));
        }
        if let Some(conflict) = cause.downcast_ref::<WriteConflict>() {
            return Some(sqlstate_error(
                &SqlState::from_code(conflict.sqlstate()),
                conflict.to_string(),
            ));
        }
        if let Some(violation) =
            cause.downcast_ref::<lakesoul_datafusion::write_mode::NotNullViolation>()
        {
            return Some(sqlstate_error(
                &SqlState::NOT_NULL_VIOLATION,
                violation.to_string(),
            ));
        }
        if let Some(violation) = cause
            .downcast_ref::<datafusion::arrow::error::ArrowError>()
            .and_then(WriteViolation::from_runtime_arrow)
        {
            return Some(user_error(violation.sqlstate(), violation.to_string()));
        }
        let metadata = cause.downcast_ref::<LakeSoulMetaDataError>()?;
        let code = match metadata {
            LakeSoulMetaDataError::CommitConflict(_) => {
                SqlState::T_R_SERIALIZATION_FAILURE
            }
            LakeSoulMetaDataError::PostgresError(source) => source
                .code()
                .filter(|code| metadata_retry_sqlstate(code))?
                .clone(),
            LakeSoulMetaDataError::InsertCommitOutcomeUnknown(_) => {
                SqlState::T_R_STATEMENT_COMPLETION_UNKNOWN
            }
            _ => return None,
        };
        Some(sqlstate_error(&code, metadata.to_string()))
    }) {
        Ok(Some(mapped)) => return mapped,
        Err(_) => return PgWireError::ApiError(Box::new(error)),
        Ok(None) => {}
    }
    // A distributed stage re-encodes an error as text, so the typed cause is
    // gone. The encoder tags its message with the SQLSTATE marker.
    let flattened = error.to_string();
    if let Some(sqlstate) =
        lakesoul_datafusion::write_mode::EncodedViolation::sqlstate_of(&flattened)
    {
        return user_error(sqlstate, flattened);
    }
    PgWireError::ApiError(Box::new(error))
}

fn internal(message: &str) -> PgWireError {
    sqlstate_error(&SqlState::INTERNAL_ERROR, message)
}
