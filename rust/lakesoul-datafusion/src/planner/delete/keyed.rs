// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Planning and execution of SQL `DELETE` on a LakeSoul primary-key table.
//!
//! A primary-key table's live rows are a merge-on-read view of one or more
//! files per range partition and hash bucket. A SQL delete therefore cannot
//! append a tombstone: the DELETE rewrites the affected range partitions.
//! [`execute_delete`] first evaluates the statement predicate exactly once per
//! visible row and records the primary keys it matched. A partition with no
//! match is left untouched. Every other partition is scanned again without the
//! predicate (so a volatile predicate cannot produce a different survivor set
//! on the rewrite pass), the matched keys are dropped, the survivors are
//! written as new files, and one `UpdateCommit` retires the partition's old
//! active files and publishes the survivors. A partition whose rows all match
//! produces a delete-only commit.
//!
//! The statement binds one primary-metadata snapshot before the rewrite (see
//! [`SnapshotMode::Capture`]). The snapshot covers the old-row scans and the
//! commit's version check, so a concurrent writer makes the statement fail
//! with a retryable conflict instead of silently rebasing it. Inside a
//! transaction block the [`crate::write_mode::StagedWrite`] is handed to the
//! block sink; its `COMMIT` publishes the rewrite.
//!
//! All files of a statement are owned by this module until they are published
//! (or staged): a cancelled or definitively failed statement removes the files
//! it created, while an unknown commit outcome retains them because the
//! metadata layer may have published them already. Old files named by a `Del`
//! operation are never unlinked; older snapshots still reference them.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{Array, ArrayRef, BooleanArray, UInt64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaBuilder, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, ParamValues, ScalarValue, TableReference};
use datafusion::datasource::{DefaultTableSource, TableProvider, source_as_provider};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::dml::{DmlStatement, WriteOp};
use datafusion::logical_expr::logical_plan::{SubqueryAlias, TableScanBuilder};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, TableSource, TableType,
};
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, Literal};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, PlanProperties,
    SendableRecordBatchStream, execute_stream,
};
use datafusion::physical_planner::PhysicalPlanner;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    Delete, Expr as SqlExpr, FromTable, GroupByExpr, Ident, Query, Select, SelectFlavor,
    SelectItem, SetExpr, Statement, TableFactor, TableWithJoins, Value,
};
use datafusion::sql::sqlparser::ast::{Visit, Visitor};
use futures::StreamExt;
use lakesoul_metadata::TransactionTableCommit;
use lakesoul_metadata::error::LakeSoulMetaDataError;
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, DataFileOp, FileOp, PartitionInfo, TableInfo, Uuid,
};
use rootcause::compat::boxed_error::IntoBoxedError;

use super::super::physical_planner::LakeSoulPhysicalPlanner;
use super::super::update::{RuntimeSubqueryGuard, SnapshotMode};
use crate::catalog::LakeSoulProviderOptions;
use crate::datasource::file_format::{
    CommittedFile, LakeSoulWriteExec, PartitionedFile, collect_reports, maintain_indexes,
    remove_files,
};
use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::distributed::planner::{local_key_scan_session, plan_contains_subquery};
use crate::write_mode::{
    FixedSnapshot, FixedSnapshotCommitKind, LakeSoulDeferredCommit,
    LakeSoulFixedSnapshot, LakeSoulSnapshotGuard, StagedWrite, UpdateUnsupported,
    WriteConflict, same_table_definition,
};

/// SQLSTATE `feature_not_supported`.
pub const FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE `undefined_table`.
pub const UNDEFINED_TABLE: &str = "42P01";

/// Column name of the predicate result the analysis plan carries.
const MATCHED_COLUMN: &str = "__lakesoul_delete_matched";
const PARTITION_COLUMN: &str = "__lakesoul_delete_partition";

type PartitionFiles = (PartitionInfo, Vec<DataFileInfo>);

/// The identity a prepared `DELETE` was analysed against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteIdentity {
    pub table_id: String,
    pub table_namespace: String,
    pub table_name: String,
}

/// A planned `DELETE`, and (when captured) the snapshot it must execute with.
///
/// Keep this value alive until the statement has been executed: dropping it
/// removes the fixed snapshot from the session.
pub struct PlannedDelete {
    /// The plan a wire front end hands back from Parse. Its DML target is the
    /// resolved LakeSoul provider, so a prepared statement can recover the
    /// table identity it was analysed against.
    pub plan: LogicalPlan,
    /// The resolved target's table id.
    pub table_id: String,
    /// The resolved identity, including the namespace and table name.
    pub identity: DeleteIdentity,
    provider: Arc<dyn TableProvider>,
    table_info: Arc<TableInfo>,
    schema: SchemaRef,
    primary_keys: Vec<String>,
    marker: String,
    has_predicate: bool,
    snapshot: Option<Arc<Vec<PartitionInfo>>>,
    _snapshot_guard: Option<LakeSoulSnapshotGuard>,
}

impl PlannedDelete {
    /// The plan a wire front end returns from Parse.
    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    /// Durable table definition used to validate and publish the rewrite.
    pub fn table_info(&self) -> &TableInfo {
        &self.table_info
    }
}

impl fmt::Debug for PlannedDelete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlannedDelete")
            .field("identity", &self.identity)
            .field("has_snapshot", &self.snapshot.is_some())
            .finish_non_exhaustive()
    }
}

/// Why a `DELETE` could not be planned.
#[derive(Debug)]
pub enum DeletePlanError {
    /// The statement shape is outside the supported boundary.
    Unsupported(String),
    /// The table kind does not support a read-modify-write rewrite.
    Table(UpdateUnsupported),
    /// The target table does not exist.
    TableNotFound(String),
    /// The table was dropped and recreated between Parse and Execute.
    IdentityChanged { table: String },
    /// A WHERE predicate must be boolean.
    PredicateType(DataType),
    /// The predicate itself calls a window function (SQLSTATE `42P20`).
    WindowInWhere,
    /// The predicate itself calls an aggregate function (SQLSTATE `42803`).
    AggregateInWhere,
    /// The session has no per-statement snapshot handle.
    MissingSnapshotHandle,
    /// Planning itself failed.
    DataFusion(DataFusionError),
}

impl DeletePlanError {
    /// PostgreSQL SQLSTATE for this planning failure.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::Unsupported(_) | Self::Table(_) => FEATURE_NOT_SUPPORTED,
            Self::TableNotFound(_) | Self::IdentityChanged { .. } => UNDEFINED_TABLE,
            Self::PredicateType(_) => "42804",
            Self::WindowInWhere => "42P20",
            Self::AggregateInWhere => "42803",
            Self::MissingSnapshotHandle | Self::DataFusion(_) => "XX000",
        }
    }
}

impl fmt::Display for DeletePlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(what) => {
                write!(f, "DELETE with {what} is not supported")
            }
            Self::Table(reason) => match reason {
                UpdateUnsupported::NoPrimaryKey => write!(
                    f,
                    "DELETE requires a primary key: LakeSoul has no row identity in \
                     this table"
                ),
                UpdateUnsupported::Cdc => write!(
                    f,
                    "DELETE is not supported on a CDC LakeSoul table: changes are \
                     written as CDC events"
                ),
                UpdateUnsupported::AppendOnly => {
                    write!(f, "DELETE is not supported on an appendOnly LakeSoul table")
                }
                UpdateUnsupported::CustomMergeOperator => write!(
                    f,
                    "DELETE is not supported on a table with a non-overwrite merge \
                     operator"
                ),
            },
            Self::TableNotFound(table) => {
                write!(f, "relation \"{table}\" does not exist")
            }
            Self::IdentityChanged { table } => write!(
                f,
                "relation \"{table}\" was dropped and recreated; reparse the statement"
            ),
            Self::PredicateType(data_type) => {
                write!(
                    f,
                    "argument of WHERE must be type boolean, not type {data_type}"
                )
            }
            Self::WindowInWhere => {
                write!(f, "window functions are not allowed in WHERE")
            }
            Self::AggregateInWhere => {
                write!(f, "aggregate functions are not allowed in WHERE")
            }
            Self::MissingSnapshotHandle => write!(
                f,
                "the session has no LakeSoul fixed-snapshot handle; a statement \
                 snapshot cannot be pinned"
            ),
            Self::DataFusion(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for DeletePlanError {}

impl From<DataFusionError> for DeletePlanError {
    fn from(error: DataFusionError) -> Self {
        Self::DataFusion(error)
    }
}

/// The single target of a `DELETE`, or why the statement cannot be bound.
///
/// PostgreSQL's parser models `DELETE FROM` as a list of table-with-joins
/// items; LakeSoul accepts exactly one base table and no joins. The PostgreSQL
/// front end uses this to resolve the same target the planner will use.
pub fn delete_table(delete: &Delete) -> Result<&TableWithJoins, DeletePlanError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    let [table] = tables.as_slice() else {
        return Err(DeletePlanError::Unsupported(
            "a DELETE target that is not exactly one table".to_string(),
        ));
    };
    if !table.joins.is_empty() {
        return Err(DeletePlanError::Unsupported("joins".to_string()));
    }
    match &table.relation {
        TableFactor::Table { .. } => Ok(table),
        _ => Err(DeletePlanError::Unsupported(
            "a DELETE target that is not a table".to_string(),
        )),
    }
}

/// Reject clauses LakeSoul's delete path does not express.
pub fn reject_clauses(delete: &Delete) -> Result<(), DeletePlanError> {
    delete_table(delete)?;
    if !delete.tables.is_empty() {
        return Err(DeletePlanError::Unsupported(
            "a multi-table target list".to_string(),
        ));
    }
    if delete.using.is_some() {
        return Err(DeletePlanError::Unsupported("DELETE ... USING".to_string()));
    }
    if delete.returning.is_some() {
        return Err(DeletePlanError::Unsupported("RETURNING".to_string()));
    }
    if delete.output.is_some() {
        return Err(DeletePlanError::Unsupported("an OUTPUT clause".to_string()));
    }
    if !delete.order_by.is_empty() {
        return Err(DeletePlanError::Unsupported("ORDER BY".to_string()));
    }
    if delete.limit.is_some() {
        return Err(DeletePlanError::Unsupported("LIMIT".to_string()));
    }
    if !delete.optimizer_hints.is_empty() {
        return Err(DeletePlanError::Unsupported("optimizer hints".to_string()));
    }
    Ok(())
}

/// Plan one `DELETE` against `table_ref`.
///
/// With [`SnapshotMode::Capture`] the target's partition versions are read
/// from the primary before execution and installed in the session config, so
/// every scan of the same table in this statement replays them. The commit
/// validates the same versions; a concurrent writer fails the statement with
/// a retryable conflict instead of silently rebasing it.
pub async fn plan_delete(
    session: &SessionContext,
    delete: &Delete,
    table_ref: TableReference,
    mode: SnapshotMode,
) -> Result<PlannedDelete, DeletePlanError> {
    let table_name = table_ref.to_string();

    let provider = session
        .table_provider(table_ref.clone())
        .await
        .map_err(|error| {
            if is_table_not_found(&error) {
                DeletePlanError::TableNotFound(table_name.clone())
            } else {
                DeletePlanError::DataFusion(error)
            }
        })?;
    plan_delete_with_provider(session, delete, table_ref, mode, provider).await
}

/// Plan a keyed rewrite using its already-resolved target provider.
pub async fn plan_delete_with_provider(
    session: &SessionContext,
    delete: &Delete,
    table_ref: TableReference,
    mode: SnapshotMode,
    provider: Arc<dyn TableProvider>,
) -> Result<PlannedDelete, DeletePlanError> {
    reject_clauses(delete)?;
    let table = delete_table(delete)?.clone();
    let provider_source = Arc::clone(&provider);
    let provider: &dyn std::any::Any = provider.as_ref();
    let provider = provider
        .downcast_ref::<LakeSoulTableProvider>()
        .ok_or_else(|| {
            DeletePlanError::Unsupported(
                "a target relation that is not a LakeSoul table".to_string(),
            )
        })?;

    // Re-read the durable definition. A catalog provider may have been built
    // from a replica or a cached view; the effective CDC/append-only/no-key
    // verdict must reflect the committed definition even for `WHERE false`.
    let authoritative = match provider.primary_table_info().await {
        Ok(info) => info,
        Err(LakeSoulMetaDataError::NotFound(_)) => {
            return Err(DeletePlanError::IdentityChanged {
                table: provider.table_info().table_name.clone(),
            });
        }
        Err(error) => {
            return Err(DeletePlanError::DataFusion(DataFusionError::External(
                Box::new(error),
            )));
        }
    };
    let provider_info = provider.table_info();
    if !same_table_definition(&authoritative, &provider_info) {
        return Err(DeletePlanError::IdentityChanged {
            table: provider_info.table_name.clone(),
        });
    }
    if let Some(reason) = LakeSoulTableProvider::update_unsupported_for(
        &authoritative,
        provider.has_custom_merge_operators(),
    ) {
        return Err(DeletePlanError::Table(reason));
    }
    // The durable properties are not the only source of the effective
    // configuration: a native provider may carry CDC/merge settings directly
    // in its io config without repeating them as table properties.
    if let Some(reason) = provider.update_unsupported() {
        return Err(DeletePlanError::Table(reason));
    }

    let schema = provider.schema();
    let primary_keys = provider.primary_key_columns().to_vec();

    let marker = internal_column(&schema, MATCHED_COLUMN);
    let analysis_query =
        analysis_query(&table, &schema, &marker, delete.selection.as_ref());
    let analysis_plan = match session
        .state()
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Query(
            Box::new(analysis_query),
        ))))
        .await
    {
        Ok(plan) => plan,
        Err(error) => {
            // A predicate a `WHERE` rejects (an aggregate is the reachable
            // case) also fails this projection plan, with a message about the
            // SELECT list. Ask the `WHERE` analysis so the client learns the
            // actual reason, then keep the projection error otherwise.
            if let Some(selection) = &delete.selection {
                validate_where(session, &table, selection).await?;
            }
            return Err(DeletePlanError::DataFusion(error));
        }
    };

    // The query planner resolved the target again. If a DROP/recreate slipped
    // between the provider lookup above and this resolution, the plan belongs
    // to another table identity; never hand it a snapshot captured for the old
    // one.
    let planned_id = scan_table_id(&analysis_plan);
    if planned_id.as_deref() != Some(provider.table_info().table_id.as_str()) {
        return Err(DeletePlanError::IdentityChanged {
            table: provider_info.table_name.clone(),
        });
    }
    let predicate =
        predicate_from_projection(&analysis_plan, &marker).ok_or_else(|| {
            DataFusionError::Plan(
                "DELETE analysis did not retain its predicate".to_string(),
            )
        })?;
    if let LogicalPlan::Projection(projection) = &analysis_plan
        && let Ok(data_type) = predicate.get_type(projection.input.schema())
        && !is_boolean_predicate(&data_type)
    {
        return Err(DeletePlanError::PredicateType(data_type));
    }
    // A non-boolean predicate is reported by the type check above, so the
    // `WHERE` analysis only has to reject what the projection path accepts.
    if let Some(selection) = &delete.selection {
        validate_where(session, &table, selection).await?;
    }

    let source = Arc::new(DefaultTableSource::new(Arc::clone(&provider_source)))
        as Arc<dyn TableSource>;
    let plan = LogicalPlan::Dml(DmlStatement::new(
        table_ref.clone(),
        source,
        WriteOp::Delete,
        Arc::new(analysis_plan),
    ));

    let identity = DeleteIdentity {
        table_id: provider.table_info().table_id.clone(),
        table_namespace: provider.table_info().table_namespace.clone(),
        table_name: provider.table_info().table_name.clone(),
    };

    let mut snapshot = None;
    let mut snapshot_guard = None;
    if mode == SnapshotMode::Capture {
        provider.lock_transaction_table().await?;
        let captured = provider.primary_snapshot().await.map_err(|report| {
            DeletePlanError::DataFusion(DataFusionError::External(
                report.into_boxed_error(),
            ))
        })?;
        let handle = session
            .state()
            .config()
            .get_extension::<LakeSoulFixedSnapshot>()
            .ok_or(DeletePlanError::MissingSnapshotHandle)?;
        let installed = handle.set(FixedSnapshot {
            table_id: identity.table_id.clone(),
            table_namespace: identity.table_namespace.clone(),
            table_name: identity.table_name.clone(),
            table_info: Arc::new(authoritative.clone()),
            partitions: Arc::clone(&captured),
            commit_kind: FixedSnapshotCommitKind::Strict,
        });
        snapshot = Some(captured);
        snapshot_guard = Some(installed);
    }

    Ok(PlannedDelete {
        plan,
        table_id: identity.table_id.clone(),
        identity,
        provider: Arc::clone(&provider_source),
        table_info: Arc::new(authoritative),
        schema,
        primary_keys,
        marker,
        has_predicate: delete.selection.is_some(),
        snapshot,
        _snapshot_guard: snapshot_guard,
    })
}

/// Parse and plan one `DELETE` statement.
///
/// Convenience for non-wire front ends and tests: the statement text is parsed
/// with DataFusion's PostgreSQL dialect, then handed to [`plan_delete`].
pub async fn plan_delete_sql(
    session: &SessionContext,
    sql: &str,
    table_ref: TableReference,
    mode: SnapshotMode,
) -> Result<PlannedDelete, DeletePlanError> {
    let statement = session
        .state()
        .sql_to_statement(sql, &datafusion::common::config::Dialect::PostgreSQL)?;
    let DfStatement::Statement(statement) = statement else {
        return Err(DeletePlanError::Unsupported(
            "a statement that is not DELETE".to_string(),
        ));
    };
    let Statement::Delete(delete) = *statement else {
        return Err(DeletePlanError::Unsupported(
            "a statement that is not DELETE".to_string(),
        ));
    };
    plan_delete(session, &delete, table_ref, mode).await
}

/// Execute one planned `DELETE`, returning the number of matched rows.
///
/// The statement rewrites every affected range partition and publishes the
/// result as one `UpdateCommit` (or stages it in the connection's block).
/// A non-boolean bound predicate returns an external
/// [`DeletePlanError::PredicateType`] before any rows are scanned.
pub async fn execute_delete(
    session: &SessionContext,
    planned: PlannedDelete,
    params: Option<&ParamValues>,
) -> DFResult<u64> {
    let PlannedDelete {
        plan,
        provider: provider_arc,
        table_info,
        schema,
        primary_keys,
        marker,
        has_predicate,
        snapshot,
        _snapshot_guard,
        ..
    } = planned;
    let LogicalPlan::Dml(dml) = plan else {
        return Err(DataFusionError::Internal(
            "DELETE lost its DML plan".to_string(),
        ));
    };
    let analysis_input = Arc::unwrap_or_clone(dml.input);

    let provider_any: Arc<dyn std::any::Any + Send + Sync> = provider_arc;
    let provider = provider_any
        .downcast::<LakeSoulTableProvider>()
        .map_err(|_| {
            DataFusionError::Plan("DELETE target is not a LakeSoul table".to_string())
        })?;

    let snapshot = snapshot.ok_or_else(|| {
        DataFusionError::Execution(
            "DELETE must be planned with SnapshotMode::Capture before execution"
                .to_string(),
        )
    })?;

    let analysis_input = match params {
        Some(params) => analysis_input.replace_params_with_values(params)?,
        None => analysis_input,
    };
    let scan_input = match &analysis_input {
        LogicalPlan::Projection(projection) => (*projection.input).clone(),
        _ => {
            return Err(DataFusionError::Plan(
                "DELETE analysis did not produce a projection".to_string(),
            ));
        }
    };
    let predicate = if has_predicate {
        let predicate =
            predicate_from_projection(&analysis_input, &marker).ok_or_else(|| {
                DataFusionError::Plan(
                    "DELETE analysis did not retain its predicate".to_string(),
                )
            })?;
        let data_type = predicate.get_type(scan_input.schema())?;
        if !is_boolean_predicate(&data_type) {
            return Err(DataFusionError::External(Box::new(
                DeletePlanError::PredicateType(data_type),
            )));
        }
        // `WHERE true` is the no-predicate case: delete every visible row
        // without materialising every primary key first.
        if literal_true(&predicate) {
            None
        } else {
            Some(predicate)
        }
    } else {
        None
    };
    // Keep an uncorrelated scalar subquery as an expression while this
    // statement is optimized: turning it into a join would duplicate rows and
    // corrupt both the match count and the survivor set.
    let _subquery_guard = plan_contains_subquery(&analysis_input)
        .then(|| RuntimeSubqueryGuard::install(session));
    let state = session.state();
    let task_ctx = session.task_ctx();

    let partitions = provider
        .list_partition_file_infos_for_scan(&state, &[], Some(Arc::clone(&snapshot)))
        .await
        .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;

    let mut commits = Vec::new();
    let mut rows = Vec::new();
    let mut deleted = 0u64;
    let mut files = NewFilesGuard::new(Arc::clone(&task_ctx));

    if predicate.is_none() {
        // No WHERE: every visible row matches, so no partition predicate is
        // evaluated and every active partition becomes a delete-only commit.
        deleted = count_rows(&state, &scan_input, &task_ctx).await?;
        if deleted == 0 {
            return Ok(0);
        }
        for (partition, active) in &partitions {
            if active.is_empty() {
                continue;
            }
            commits.push(update_commit(&table_info, partition, active, Vec::new()));
            rows.push((partition.partition_desc.clone(), 0));
        }
    } else {
        let predicate = predicate.expect("checked above");
        let key_fields = key_fields(&schema, &primary_keys)?;

        let partitions = Arc::new(partitions);
        let mut matched = if has_membership_subquery(&analysis_input)? {
            let partition_column = internal_column(&schema, PARTITION_COLUMN);
            let mut tagged_schema = SchemaBuilder::from(schema.as_ref());
            tagged_schema.push(Field::new(&partition_column, DataType::UInt64, false));
            let source = Arc::new(DefaultTableSource::new(Arc::new(DeleteTarget {
                provider: Arc::clone(&provider),
                partitions: Arc::clone(&partitions),
                schema: Arc::new(tagged_schema.finish()),
            })));
            let target = fixed_target_plan(&scan_input, source)?;
            let matched = scan_subquery_matches(
                &state,
                target,
                predicate.clone(),
                &schema,
                &primary_keys,
                &key_fields,
                &partition_column,
                partitions.len(),
                &task_ctx,
            )
            .await?;
            Some(matched)
        } else {
            None
        };

        for (id, (partition, active)) in partitions.iter().enumerate() {
            if active.is_empty() {
                continue;
            }
            let matched_keys = match &mut matched {
                Some(matched) => match matched.remove(&id) {
                    Some(keys) => Some(keys),
                    None => continue,
                },
                None => None,
            };
            let source = Arc::new(DefaultTableSource::new(Arc::new(DeletePartition {
                provider: Arc::clone(&provider),
                partitions: Arc::clone(&partitions),
                id,
            })));
            let partition_scan = fixed_target_plan(&scan_input, source)?;
            let (keys, matched_rows, expected_survivors) =
                if let Some(keys) = matched_keys {
                    let matched_rows = keys.len() as u64;
                    (keys, matched_rows, None)
                } else {
                    let scan = scan_matched(
                        &state,
                        partition_scan.clone(),
                        &predicate,
                        &schema,
                        &primary_keys,
                        &key_fields,
                        &marker,
                        &task_ctx,
                    )
                    .await?;
                    if scan.matched == 0 {
                        continue;
                    }
                    if scan.matched == scan.total {
                        // The first pass counted every row. No rewrite is needed.
                        deleted += scan.matched;
                        commits.push(update_commit(
                            &table_info,
                            partition,
                            active,
                            Vec::new(),
                        ));
                        rows.push((partition.partition_desc.clone(), 0));
                        continue;
                    }
                    (scan.keys, scan.matched, Some(scan.total - scan.matched))
                };
            let counts = expected_survivors
                .is_none()
                .then(|| Arc::new(RewriteCounts::default()));

            let (mut survivors, attempted) = write_survivors(
                &state,
                partition_scan,
                &schema,
                &primary_keys,
                keys,
                &table_info,
                &task_ctx,
                counts.clone(),
            )
            .await?;
            // Own every path the writer opened before checking the report: a
            // rejected or truncated report must not leak a written file.
            files.add(attempted);
            let expected_survivors = if let Some(counts) = counts {
                if counts.removed.load(Ordering::Relaxed) != matched_rows {
                    return Err(DataFusionError::Internal(format!(
                        "DELETE did not remove its matched keys from partition {}",
                        partition.partition_desc,
                    )));
                }
                counts.kept.load(Ordering::Relaxed)
            } else {
                expected_survivors.expect("the first pass counted the survivors")
            };
            let (adds, survivor_rows) = survivors
                .remove(&partition.partition_desc)
                .unwrap_or_default();
            if !survivors.is_empty() || survivor_rows != expected_survivors {
                return Err(DataFusionError::Internal(format!(
                    "DELETE rewrite did not preserve exactly the survivors of partition {}",
                    partition.partition_desc,
                )));
            }
            deleted += matched_rows;
            commits.push(update_commit(&table_info, partition, active, adds));
            rows.push((partition.partition_desc.clone(), survivor_rows));
        }
    }

    if commits.is_empty() {
        if deleted == 0 {
            return Ok(0);
        }
        return Err(DataFusionError::Internal(
            "DELETE matched rows but found no active partition files".to_string(),
        ));
    }

    let base_versions = (*snapshot).clone();
    let staged = LakeSoulDeferredCommit::from_context(session);
    if let Some(sink) = staged {
        // `stage` is synchronous: once it returns, the block owns the files.
        match sink.stage(StagedWrite {
            table_info: Arc::clone(&table_info),
            data_commits: commits,
            expected: Some(base_versions),
            rows,
        }) {
            Ok(()) => {
                files.disarm();
                Ok(deleted)
            }
            Err(error) => {
                files.remove().await;
                Err(error)
            }
        }
    } else {
        // Once publication starts, its task owns the files. A cancelled
        // client request must not interrupt publication or its cleanup.
        let index_files = index_files(&commits, &rows);
        let client = Arc::clone(&provider.client);
        let commit = TransactionTableCommit {
            table_info: (*table_info).clone(),
            data_commits: commits,
            expected: Some(base_versions),
        };
        let result = tokio::spawn(async move {
            // Disarm before the round trip: a panic after sending COMMIT
            // cannot prove the files are unreferenced.
            let paths = files.take();
            let result = client.commit_transaction(vec![commit]).await;
            if matches!(&result, Err(error)
                if !matches!(error, LakeSoulMetaDataError::InsertCommitOutcomeUnknown(_)))
                && let Err(error) = remove_files(&files.context, &paths).await
            {
                tracing::warn!(%error, "failed to clean up an unpublished DELETE");
            }
            result
        })
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        match result {
            Ok(_) => {
                // A rewrite replaces a partition's file set, so index
                // maintenance must see the surviving files, not the files the
                // commit retired. The commit already happened; an index
                // failure is reported but cannot roll it back.
                let object_store_options =
                    LakeSoulProviderOptions::from_session(&state).object_store_options;
                let table_name =
                    format!("{}.{}", table_info.table_namespace, table_info.table_name);
                if let Err(error) = maintain_indexes(
                    &provider.client,
                    &table_name,
                    &primary_keys,
                    &object_store_options,
                    &index_files,
                )
                .await
                {
                    tracing::warn!(
                        table = %table_name,
                        %error,
                        "DELETE was published but index maintenance failed"
                    );
                }
                Ok(deleted)
            }
            Err(error) => Err(metadata_error(error)),
        }
    }
}

/// What the first pass learned about one range partition.
struct MatchedScan {
    total: u64,
    matched: u64,
    keys: HashSet<Vec<u8>>,
}

/// Evaluate the predicate once for one partition and collect matched keys.
#[allow(clippy::too_many_arguments)]
async fn scan_matched(
    state: &datafusion::execution::SessionState,
    scan_input: LogicalPlan,
    predicate: &Expr,
    schema: &SchemaRef,
    primary_keys: &[String],
    key_fields: &[SortField],
    marker: &str,
    task_ctx: &Arc<TaskContext>,
) -> DFResult<MatchedScan> {
    let projection = primary_keys
        .iter()
        .map(|key| Expr::Column(Column::from_name(key)).alias(key))
        .chain(std::iter::once(predicate.clone().alias(marker)))
        .collect::<Vec<_>>();
    let plan = LogicalPlanBuilder::from(scan_input)
        .project(projection)?
        .build()?;
    let physical = state.create_physical_plan(&plan).await?;
    let mut stream = execute_stream(physical, Arc::clone(task_ctx))?;

    let key_types = primary_keys
        .iter()
        .map(|key| schema.field_with_name(key).map(|f| f.data_type().clone()))
        .collect::<Result<Vec<_>, _>>()?;
    let converter = RowConverter::new(key_fields.to_vec())?;
    let mut total = 0u64;
    let mut matched = 0u64;
    let mut keys = HashSet::new();

    while let Some(batch) = stream.next().await {
        let batch = batch?;
        total += batch.num_rows() as u64;
        let matched_array = batch.column_by_name(marker).ok_or_else(|| {
            DataFusionError::Internal(
                "DELETE predicate result column is missing".to_string(),
            )
        })?;
        let normalized;
        let matched_array = match matched_array.data_type() {
            DataType::Boolean => matched_array,
            DataType::Null => continue,
            data_type @ DataType::Dictionary(_, _) if is_boolean_predicate(data_type) => {
                normalized = cast(matched_array, &DataType::Boolean)?;
                &normalized
            }
            data_type => {
                return Err(DataFusionError::Internal(format!(
                    "DELETE predicate result is not boolean: {data_type}"
                )));
            }
        };
        let matched_array = matched_array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "DELETE predicate result is not boolean".to_string(),
                )
            })?;
        let count = matched_array.true_count() as u64;
        if count == 0 {
            continue;
        }
        matched += count;
        // Arrow's filter keeps only TRUE; NULL is not a match.
        let matched_batch = arrow::compute::filter_record_batch(&batch, matched_array)?;
        let key_arrays = primary_keys
            .iter()
            .zip(&key_types)
            .map(|(key, data_type)| {
                let column = matched_batch.column_by_name(key).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "DELETE key column '{key}' is missing"
                    ))
                })?;
                cast(column, data_type)
            })
            .collect::<Result<Vec<ArrayRef>, _>>()?;
        let rows = converter.convert_columns(&key_arrays)?;
        for row in rows.iter() {
            keys.insert(row.as_ref().to_vec());
        }
    }

    Ok(MatchedScan {
        total,
        matched,
        keys,
    })
}

/// Evaluate one real WHERE over all outer partitions, before writing any
/// files. Only the matched (partition ID, key) pairs cross into the rewrite.
#[allow(clippy::too_many_arguments)]
async fn scan_subquery_matches(
    state: &SessionState,
    target: LogicalPlan,
    predicate: Expr,
    schema: &Schema,
    primary_keys: &[String],
    key_fields: &[SortField],
    partition_column: &str,
    partition_count: usize,
    task_ctx: &Arc<TaskContext>,
) -> DFResult<HashMap<usize, HashSet<Vec<u8>>>> {
    let columns = primary_keys
        .iter()
        .map(|key| Expr::Column(Column::from_name(key)))
        .chain(std::iter::once(Expr::Column(Column::from_name(
            partition_column,
        ))))
        .collect::<Vec<_>>();
    let plan = LogicalPlanBuilder::from(target)
        .filter(predicate)?
        .project(columns)?
        .build()?;
    let state = local_key_scan_session(state)?;
    let plan = state.optimize(&plan)?;
    if has_membership_subquery(&plan)? {
        return Err(unsupported_subquery(
            "a subquery that cannot be decorrelated",
        ));
    }
    // Partition IDs refer to this coordinator's captured file list. Do not
    // replan this scan or split its subquery execution across worker stages.
    let physical = LakeSoulPhysicalPlanner::new()
        .create_physical_plan(&plan, &state)
        .await?;
    let mut stream = execute_stream(physical, Arc::clone(task_ctx))?;
    let converter = RowConverter::new(key_fields.to_vec())?;
    let mut matched = HashMap::<usize, HashSet<Vec<u8>>>::new();
    let key_types = primary_keys
        .iter()
        .map(|key| schema.field_with_name(key).map(Field::data_type))
        .collect::<Result<Vec<_>, _>>()?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let ids = batch
            .column_by_name(partition_column)
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                DataFusionError::Internal("DELETE lost its partition ID".into())
            })?;
        let keys = primary_keys
            .iter()
            .zip(&key_types)
            .map(|(key, data_type)| {
                let value = batch.column_by_name(key).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "DELETE key column '{key}' is missing"
                    ))
                })?;
                Ok(cast(value, data_type)?)
            })
            .collect::<DFResult<Vec<_>>>()?;
        let keys = converter.convert_columns(&keys)?;
        for (id, key) in ids.iter().zip(keys.iter()) {
            let id = id
                .and_then(|id| usize::try_from(id).ok())
                .filter(|&id| id < partition_count)
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "DELETE produced an invalid partition ID".into(),
                    )
                })?;
            matched.entry(id).or_default().insert(key.as_ref().to_vec());
        }
    }
    Ok(matched)
}

/// Rewrite one partition's survivors and return the writer's file reports.
#[allow(clippy::too_many_arguments)]
async fn write_survivors(
    state: &datafusion::execution::SessionState,
    scan_input: LogicalPlan,
    schema: &SchemaRef,
    primary_keys: &[String],
    keys: HashSet<Vec<u8>>,
    table_info: &Arc<TableInfo>,
    task_ctx: &Arc<TaskContext>,
    counts: Option<Arc<RewriteCounts>>,
) -> DFResult<(PartitionedFile, Vec<String>)> {
    let projection = schema
        .fields()
        .iter()
        .map(|field| Expr::Column(Column::from_name(field.name())).alias(field.name()))
        .collect::<Vec<_>>();
    let plan = LogicalPlanBuilder::from(scan_input)
        .project(projection)?
        .build()?;
    let physical = state.create_physical_plan(&plan).await?;
    let input = Arc::new(SurvivorFilterExec::try_new(
        physical,
        Arc::new(keys),
        primary_keys,
        schema,
        counts,
    )?);

    let writer = LakeSoulWriteExec::new(input, None, Arc::clone(table_info))
        .map_err(|report| DataFusionError::External(report.into_boxed_error()))?
        .with_task_partitioning();
    let attempted = writer.attempted_files();
    let writer: Arc<dyn ExecutionPlan> = Arc::new(writer);
    let mut stream = execute_stream(writer, Arc::clone(task_ctx))?;
    let mut reports = PartitionedFile::new();
    while let Some(batch) = stream.next().await {
        if let Err(error) = batch.and_then(|batch| collect_reports(&batch, &mut reports))
        {
            let paths = std::mem::take(&mut *attempted.lock().await);
            if let Err(cleanup) = remove_files(task_ctx, &paths).await {
                tracing::warn!(%cleanup, "failed to clean up an unpublished DELETE");
            }
            return Err(error);
        }
    }
    let attempted = std::mem::take(&mut *attempted.lock().await);
    Ok((reports, attempted))
}

/// Count every visible row of the target at the fixed snapshot.
async fn count_rows(
    state: &datafusion::execution::SessionState,
    scan_input: &LogicalPlan,
    task_ctx: &Arc<TaskContext>,
) -> DFResult<u64> {
    let plan = LogicalPlanBuilder::from(scan_input.clone())
        .aggregate(
            Vec::<Expr>::new(),
            vec![datafusion::functions_aggregate::count::count_all()],
        )?
        .build()?;
    let physical = state.create_physical_plan(&plan).await?;
    let mut stream = execute_stream(physical, Arc::clone(task_ctx))?;
    let Some(batch) = stream.next().await else {
        return Ok(0);
    };
    let batch = batch?;
    if batch.num_rows() == 0 {
        return Ok(0);
    }
    match datafusion::scalar::ScalarValue::try_from_array(batch.column(0), 0)? {
        datafusion::scalar::ScalarValue::UInt64(Some(value)) => Ok(value),
        datafusion::scalar::ScalarValue::Int64(Some(value)) => Ok(value.max(0) as u64),
        other => Err(DataFusionError::Internal(format!(
            "DELETE row count has unexpected type {other:?}"
        ))),
    }
}

/// Both passes read the exact same partition file list. SQL partition values
/// (notably empty strings and NULLs) are not metadata partition identifiers.
#[derive(Debug)]
struct DeletePartition {
    provider: Arc<LakeSoulTableProvider>,
    partitions: Arc<Vec<PartitionFiles>>,
    id: usize,
}

#[async_trait]
impl TableProvider for DeletePartition {
    fn schema(&self) -> SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.provider
            .scan_fixed_partition(session, projection, &self.partitions[self.id])
            .await
    }
}

/// The match query sees all the outer target's captured partitions at once.
/// Tag each scan with its index in the file list, not a value derived from SQL
/// partition columns. Only the outer target uses this source.
#[derive(Debug)]
struct DeleteTarget {
    provider: Arc<LakeSoulTableProvider>,
    partitions: Arc<Vec<PartitionFiles>>,
    schema: SchemaRef,
}

#[async_trait]
impl TableProvider for DeleteTarget {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let id_column = self.schema.fields().len() - 1;
        let projected = match projection {
            Some(indices) => indices.clone(),
            None => (0..=id_column).collect(),
        };
        let columns = projected
            .iter()
            .copied()
            .filter(|&index| index != id_column)
            .collect();
        let mut plans = Vec::new();
        for (id, partition) in self.partitions.iter().enumerate() {
            if partition.1.is_empty() {
                continue;
            }
            let scan = self
                .provider
                .scan_fixed_partition(session, Some(&columns), partition)
                .await?;
            let mut input_col = 0;
            let expressions = projected.iter().map(|&index| {
                let name = self.schema.field(index).name();
                let expr: Arc<dyn PhysicalExpr> = if index == id_column {
                    Arc::new(Literal::new(ScalarValue::UInt64(Some(id as u64))))
                } else {
                    let column = PhysicalColumn::new(name, input_col);
                    input_col += 1;
                    Arc::new(column)
                };
                (expr, name.clone())
            });
            plans.push(Arc::new(ProjectionExec::try_new(expressions, scan)?)
                as Arc<dyn ExecutionPlan>);
        }
        if plans.is_empty() {
            return Ok(Arc::new(EmptyExec::new(Arc::new(
                self.schema.project(&projected)?,
            ))));
        }
        UnionExec::try_new(plans)
    }
}

/// Repoint just the outer target, preserving its qualifiers. Rebuild the
/// schema because the statement-wide match scan also exposes a partition ID.
fn fixed_target_plan(
    scan_input: &LogicalPlan,
    source: Arc<dyn TableSource>,
) -> DFResult<LogicalPlan> {
    match scan_input {
        LogicalPlan::TableScan(scan) => Ok(LogicalPlan::TableScan(
            TableScanBuilder::new(scan.table_name.clone(), source).build()?,
        )),
        LogicalPlan::SubqueryAlias(alias) => {
            Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(fixed_target_plan(&alias.input, source)?),
                alias.alias.clone(),
            )?))
        }
        _ => Err(DataFusionError::Internal(
            "DELETE analysis did not produce a single target scan".to_string(),
        )),
    }
}

/// The active files and row counts of each rewritten partition.
fn index_files(
    commits: &[DataCommitInfo],
    rows: &[(String, u64)],
) -> HashMap<String, (Vec<String>, u64)> {
    let row_counts = rows
        .iter()
        .map(|(partition, rows)| (partition.as_str(), *rows))
        .collect::<HashMap<_, _>>();
    commits
        .iter()
        .map(|commit| {
            let files = commit
                .file_ops
                .iter()
                .filter(|op| op.file_op == FileOp::Add as i32)
                .map(|op| op.path.clone())
                .collect::<Vec<_>>();
            let rows = row_counts
                .get(commit.partition_desc.as_str())
                .copied()
                .unwrap_or(0);
            (commit.partition_desc.clone(), (files, rows))
        })
        .collect()
}

fn update_commit(
    table_info: &Arc<TableInfo>,
    partition: &PartitionInfo,
    active: &[DataFileInfo],
    adds: Vec<CommittedFile>,
) -> DataCommitInfo {
    let (high, low) = uuid::Uuid::new_v4().as_u64_pair();
    let mut file_ops = Vec::with_capacity(active.len() + adds.len());
    file_ops.extend(active.iter().map(|file| DataFileOp {
        path: file.path.clone(),
        file_op: FileOp::Del as i32,
        size: file.size,
        file_exist_cols: file.file_exist_cols.clone(),
    }));
    file_ops.extend(adds.into_iter().map(|file| DataFileOp {
        path: file.path,
        file_op: FileOp::Add as i32,
        size: file.size,
        file_exist_cols: file.file_exist_cols,
    }));
    DataCommitInfo {
        table_id: table_info.table_id.clone(),
        partition_desc: partition.partition_desc.clone(),
        commit_id: Some(Uuid { high, low }),
        file_ops,
        commit_op: CommitOp::UpdateCommit as i32,
        timestamp: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or_default(),
        committed: true,
        ..Default::default()
    }
}

/// Build the `SELECT <columns>, <predicate> AS marker FROM <target>` plan.
///
/// The predicate is evaluated once by the projection. Its result is carried
/// as a normal column so the match test is not duplicated by a second pass
/// over a volatile expression. Legality as a `WHERE` is checked separately by
/// [`validate_where`].
fn analysis_query(
    target: &TableWithJoins,
    schema: &Schema,
    marker: &str,
    predicate: Option<&SqlExpr>,
) -> Query {
    let mut projection = schema
        .fields()
        .iter()
        .map(|field| {
            let alias = Ident::with_quote('"', field.name());
            SelectItem::ExprWithAlias {
                expr: SqlExpr::Identifier(alias.clone()),
                alias,
            }
        })
        .collect::<Vec<_>>();
    let predicate = predicate
        .cloned()
        .unwrap_or_else(|| SqlExpr::Value(Value::Boolean(true).into()));
    projection.push(SelectItem::ExprWithAlias {
        expr: predicate,
        alias: Ident::with_quote('"', marker),
    });
    query_with_target(target.clone(), projection, None)
}

/// Plan the predicate where PostgreSQL plans it - as a `WHERE` clause - and
/// throw the plan away.
///
/// The statement evaluates its predicate as a projection so the match result
/// can be carried per row (see [`analysis_query`]), but a projection accepts
/// expressions a `WHERE` rejects: an aggregate or a window function calling
/// the table's rows is legal in a `SELECT` list and meaningless as a row
/// filter. Without this check such a predicate would match every row (an
/// ungrouped aggregate yields one row) or filter on a computed rank, deleting
/// rows PostgreSQL refuses to delete.
async fn validate_where(
    session: &SessionContext,
    target: &TableWithJoins,
    predicate: &SqlExpr,
) -> Result<(), DeletePlanError> {
    reject_window_in_where(predicate)?;
    // DataFusion's own `WHERE` analysis rejects an aggregate; the projection
    // path does not. Its error text is the only signal it gives.
    let plan = session
        .state()
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Query(
            Box::new(where_validation_query(target, predicate)),
        ))))
        .await
        .map_err(|error| {
            if error
                .to_string()
                .contains("not allowed in the WHERE clause")
            {
                DeletePlanError::AggregateInWhere
            } else {
                DeletePlanError::DataFusion(error)
            }
        })?;
    validate_membership_subqueries(&plan)
}

/// A mark join encodes both FALSE and UNKNOWN as FALSE. Membership is safe
/// as a direct filter conjunct, where only TRUE matters, but not as the
/// input to another expression. DataFusion's null-aware anti join also
/// does not implement per-correlation-group NULL checks for NOT IN.
fn validate_membership_subqueries(plan: &LogicalPlan) -> Result<(), DeletePlanError> {
    fn check(expr: &Expr) -> DFResult<TreeNodeRecursion> {
        expr.apply(|node| {
            let reason = match node {
                Expr::InSubquery(_) => {
                    "an IN or NOT IN subquery outside a top-level WHERE conjunct"
                }
                Expr::SetComparison(_) => "a quantified comparison subquery",
                _ => return Ok(TreeNodeRecursion::Continue),
            };
            Err(unsupported_subquery(reason))
        })
    }

    plan.apply_with_subqueries(|node| match node {
        LogicalPlan::Filter(filter) => {
            for conjunct in split_conjunction(&filter.predicate) {
                let (candidate, negated) = match conjunct {
                    Expr::Not(inner) => (inner.as_ref(), true),
                    _ => (conjunct, false),
                };
                if let Expr::InSubquery(in_query) = candidate {
                    if (negated ^ in_query.negated)
                        && !in_query.subquery.outer_ref_columns.is_empty()
                    {
                        return Err(unsupported_subquery("a correlated NOT IN subquery"));
                    }
                    check(&in_query.expr)?;
                } else {
                    check(conjunct)?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        }
        _ => node.apply_expressions(check),
    })
    .map_err(|error| match error {
        DataFusionError::External(cause) => match cause.downcast::<DeletePlanError>() {
            Ok(error) => *error,
            Err(cause) => DeletePlanError::DataFusion(DataFusionError::External(cause)),
        },
        error => DeletePlanError::DataFusion(error),
    })?;
    Ok(())
}

fn unsupported_subquery(reason: &str) -> DataFusionError {
    DataFusionError::External(Box::new(DeletePlanError::Unsupported(reason.to_string())))
}

fn has_membership_subquery(plan: &LogicalPlan) -> DFResult<bool> {
    Ok(plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|node| {
                Ok(if matches!(node, Expr::InSubquery(_) | Expr::Exists(_)) {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
        })
    })? == TreeNodeRecursion::Stop)
}

/// `SELECT true FROM <target> WHERE <predicate>`: the validation plan.
fn where_validation_query(target: &TableWithJoins, predicate: &SqlExpr) -> Query {
    query_with_target(
        target.clone(),
        vec![SelectItem::ExprWithAlias {
            expr: SqlExpr::Value(Value::Boolean(true).into()),
            alias: Ident::with_quote('"', MATCHED_COLUMN),
        }],
        Some(predicate.clone()),
    )
}

/// PostgreSQL rejects a window function in the predicate itself and allows
/// one in a subquery of the predicate. DataFusion plans the latter with the
/// window above the filter, so only the outer expression is inspected: a
/// `Query` inside the predicate is a subquery and its depth is not zero.
fn reject_window_in_where(predicate: &SqlExpr) -> Result<(), DeletePlanError> {
    let mut visitor = WindowInWhereVisitor {
        subquery_depth: 0,
        found: false,
    };
    let predicate = predicate.clone();
    let _ = predicate.visit(&mut visitor);
    if visitor.found {
        Err(DeletePlanError::WindowInWhere)
    } else {
        Ok(())
    }
}

struct WindowInWhereVisitor {
    subquery_depth: usize,
    found: bool,
}

impl Visitor for WindowInWhereVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.subquery_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &SqlExpr) -> ControlFlow<Self::Break> {
        if self.subquery_depth == 0
            && let SqlExpr::Function(function) = expression
            && function.over.is_some()
        {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn query_with_target(
    target: TableWithJoins,
    projection: Vec<SelectItem>,
    selection: Option<SqlExpr>,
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
            from: vec![target],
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

fn internal_column(schema: &Schema, name: &str) -> String {
    let mut marker = name.to_string();
    while schema.column_with_name(&marker).is_some() {
        marker.push('_');
    }
    marker
}

fn literal_true(expression: &Expr) -> bool {
    matches!(
        expression,
        Expr::Literal(datafusion::scalar::ScalarValue::Boolean(Some(true)), _)
    )
}

fn predicate_from_projection(plan: &LogicalPlan, marker: &str) -> Option<Expr> {
    let LogicalPlan::Projection(projection) = plan else {
        return None;
    };
    projection
        .expr
        .iter()
        .find_map(|expression| match expression {
            Expr::Alias(alias) if alias.name == marker => Some((*alias.expr).clone()),
            _ => None,
        })
}

fn scan_table_id(plan: &LogicalPlan) -> Option<String> {
    let mut found = None;
    let _ = plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            let provider: &dyn std::any::Any = provider.as_ref();
            if let Some(table) = provider.downcast_ref::<LakeSoulTableProvider>() {
                found = Some(table.table_info().table_id.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn key_fields(schema: &Schema, primary_keys: &[String]) -> DFResult<Vec<SortField>> {
    primary_keys
        .iter()
        .map(|key| {
            schema
                .field_with_name(key)
                .map(|field| SortField::new(field.data_type().clone()))
                .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))
        })
        .collect()
}

fn is_boolean_predicate(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean | DataType::Null => true,
        DataType::Dictionary(_, value) => is_boolean_predicate(value),
        _ => false,
    }
}

fn metadata_error(error: LakeSoulMetaDataError) -> DataFusionError {
    match error {
        error @ (LakeSoulMetaDataError::InsertConflict { .. }
        | LakeSoulMetaDataError::CommitConflict(_)) => {
            DataFusionError::External(Box::new(WriteConflict {
                detail: error.to_string(),
            }))
        }
        error => DataFusionError::External(Box::new(error)),
    }
}

fn is_table_not_found(error: &DataFusionError) -> bool {
    let message = error.to_string();
    message.contains("No table named") || message.contains("does not exist")
}

/// Keeps the new files of a DELETE statement alive until it owns them.
///
/// `take` disarms the guard before a publication whose cancellation must not
/// delete files: a dropped metadata commit is an unknown outcome. `disarm`
/// hands the files to a successful publication, and `remove` awaits the
/// definitive-failure cleanup.
struct NewFilesGuard {
    context: Arc<TaskContext>,
    files: Vec<String>,
    armed: bool,
}

impl NewFilesGuard {
    fn new(context: Arc<TaskContext>) -> Self {
        Self {
            context,
            files: Vec::new(),
            armed: true,
        }
    }

    fn add(&mut self, files: impl IntoIterator<Item = String>) {
        self.files.extend(files);
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.files.clear();
    }

    fn take(&mut self) -> Vec<String> {
        self.armed = false;
        std::mem::take(&mut self.files)
    }

    async fn remove(&mut self) {
        self.armed = false;
        let files = std::mem::take(&mut self.files);
        if files.is_empty() {
            return;
        }
        if let Err(error) = remove_files(&self.context, &files).await {
            tracing::warn!(%error, "failed to remove files of a failed DELETE");
        }
    }
}

impl Drop for NewFilesGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let files = std::mem::take(&mut self.files);
        if files.is_empty() {
            return;
        }
        let context = Arc::clone(&self.context);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(
                "dropping {} DELETE file(s) without a runtime; unreferenced files \
                 are left to GC",
                files.len()
            );
            return;
        };
        handle.spawn(async move {
            if let Err(error) = remove_files(&context, &files).await {
                tracing::warn!(
                    %error,
                    "failed to remove files of a cancelled DELETE; GC will collect them"
                );
            }
        });
    }
}

#[derive(Debug, Default)]
struct RewriteCounts {
    removed: AtomicU64,
    kept: AtomicU64,
}

/// Physical filter that drops rows whose primary key the first pass matched.
///
/// The scan is a merge-on-read view; it may produce a different physical
/// representation per format, so the key columns are cast to the table's
/// stored key types before conversion, exactly like the insert-only validator.
struct SurvivorFilterExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Arc<HashSet<Vec<u8>>>,
    key_indices: Vec<usize>,
    key_types: Vec<DataType>,
    key_fields: Vec<SortField>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    counts: Option<Arc<RewriteCounts>>,
}

impl SurvivorFilterExec {
    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        keys: Arc<HashSet<Vec<u8>>>,
        primary_keys: &[String],
        table_schema: &SchemaRef,
        counts: Option<Arc<RewriteCounts>>,
    ) -> DFResult<Self> {
        let schema = input.schema();
        let key_indices = primary_keys
            .iter()
            .map(|key| schema.index_of(key))
            .collect::<Result<Vec<_>, _>>()?;
        let key_types = primary_keys
            .iter()
            .map(|key| {
                table_schema
                    .field_with_name(key)
                    .map(|f| f.data_type().clone())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let key_fields = key_types
            .iter()
            .cloned()
            .map(SortField::new)
            .collect::<Vec<_>>();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            input.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            keys,
            key_indices,
            key_types,
            key_fields,
            schema,
            properties,
            counts,
        })
    }
}

impl fmt::Debug for SurvivorFilterExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SurvivorFilterExec").finish_non_exhaustive()
    }
}

impl datafusion::physical_plan::DisplayAs for SurvivorFilterExec {
    fn fmt_as(
        &self,
        _format: datafusion::physical_plan::DisplayFormatType,
        f: &mut fmt::Formatter,
    ) -> fmt::Result {
        f.write_str("SurvivorFilterExec")
    }
}

impl ExecutionPlanProperties for SurvivorFilterExec {
    fn output_partitioning(&self) -> &Partitioning {
        &self.properties.partitioning
    }

    fn output_ordering(&self) -> Option<&LexOrdering> {
        None
    }

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn pipeline_behavior(&self) -> EmissionType {
        EmissionType::Incremental
    }

    fn equivalence_properties(&self) -> &EquivalenceProperties {
        &self.properties.eq_properties
    }
}

impl ExecutionPlan for SurvivorFilterExec {
    fn name(&self) -> &str {
        "SurvivorFilterExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let input = children
            .into_iter()
            .next()
            .unwrap_or_else(|| Arc::clone(&self.input));
        Ok(Arc::new(Self {
            input,
            keys: Arc::clone(&self.keys),
            key_indices: self.key_indices.clone(),
            key_types: self.key_types.clone(),
            key_fields: self.key_fields.clone(),
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            counts: self.counts.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let schema = Arc::clone(&self.schema);
        let keys = Arc::clone(&self.keys);
        let key_indices = self.key_indices.clone();
        let key_types = self.key_types.clone();
        let state = SurvivorFilterState {
            input,
            keys,
            key_indices,
            key_types,
            converter: RowConverter::new(self.key_fields.clone())?,
            counts: self.counts.clone(),
        };
        let stream = futures::stream::unfold(state, next_survivor_batch);
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

struct SurvivorFilterState {
    input: SendableRecordBatchStream,
    keys: Arc<HashSet<Vec<u8>>>,
    key_indices: Vec<usize>,
    key_types: Vec<DataType>,
    converter: RowConverter,
    counts: Option<Arc<RewriteCounts>>,
}

/// Advance the survivor stream by one non-empty filtered batch.
async fn next_survivor_batch(
    mut state: SurvivorFilterState,
) -> Option<(DFResult<RecordBatch>, SurvivorFilterState)> {
    loop {
        match state.input.next().await {
            Some(Ok(batch)) => match state.keep(batch) {
                Ok(batch) if batch.num_rows() > 0 => {
                    return Some((Ok(batch), state));
                }
                Ok(_) => continue,
                Err(error) => return Some((Err(error), state)),
            },
            Some(Err(error)) => return Some((Err(error), state)),
            None => return None,
        }
    }
}

impl SurvivorFilterState {
    fn keep(&mut self, batch: RecordBatch) -> DFResult<RecordBatch> {
        let key_arrays = self
            .key_indices
            .iter()
            .zip(&self.key_types)
            .map(|(index, data_type)| cast(batch.column(*index), data_type))
            .collect::<Result<Vec<ArrayRef>, _>>()?;
        let rows = self.converter.convert_columns(&key_arrays)?;
        let mask = BooleanArray::from_iter(
            rows.iter()
                .map(|row| Some(!self.keys.contains::<[u8]>(row.as_ref()))),
        );
        let kept = mask.true_count();
        if let Some(counts) = &self.counts {
            counts.kept.fetch_add(kept as u64, Ordering::Relaxed);
            counts
                .removed
                .fetch_add((batch.num_rows() - kept) as u64, Ordering::Relaxed);
        }
        if kept == batch.num_rows() {
            return Ok(batch);
        }
        Ok(arrow::compute::filter_record_batch(&batch, &mask)?)
    }
}
