// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The physical planner for LakeSoul table.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{DFSchema, SchemaExt};
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};

use async_trait::async_trait;

use datafusion::datasource::default_table_source::DefaultTableSource;
use datafusion::logical_expr::TableSource;
use datafusion::logical_expr::{DmlStatement, WriteOp};
use lakesoul_io::helpers::{
    column_names_to_physical_expr, column_names_to_physical_sort_expr,
};
use lakesoul_io::physical_plan::RepartitionByRangeAndHashExec;
use rootcause::compat::boxed_error::IntoBoxedError;

use crate::catalog::LakeSoulProviderOptions;
use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::datasource::upsert_exec::{UpsertExec, UpsertNode};
use crate::federation::FederationTableProvider;

/// The LakeSoul provider a DML statement's source was resolved to, if any.
fn lake_soul_table_source(
    table_source: &Arc<dyn TableSource>,
) -> Option<&LakeSoulTableProvider> {
    let source = table_source.downcast_ref::<DefaultTableSource>()?;
    let provider: &dyn std::any::Any = source.table_provider.as_ref();
    provider.downcast_ref::<LakeSoulTableProvider>()
}

/// The ADBC foreign provider a DML statement targets, if any.
fn federation_table_source(
    table_source: &Arc<dyn TableSource>,
) -> Option<&FederationTableProvider> {
    let source = table_source.downcast_ref::<DefaultTableSource>()?;
    let provider: &dyn std::any::Any = source.table_provider.as_ref();
    provider.downcast_ref::<FederationTableProvider>()
}

pub struct LakeSoulPhysicalPlanner {
    default_planner: DefaultPhysicalPlanner,
}

impl LakeSoulPhysicalPlanner {
    pub fn new() -> Self {
        #[cfg(feature = "ivm")]
        let default_planner = DefaultPhysicalPlanner::with_extension_planners(vec![
            lakesoul_ivm::runtime::keyed_lookup_extension_planner(),
        ]);
        #[cfg(not(feature = "ivm"))]
        let default_planner = DefaultPhysicalPlanner::default();
        Self { default_planner }
    }
}

#[async_trait]
impl PhysicalPlanner for LakeSoulPhysicalPlanner {
    /// Create a physical plan from a logical plan
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        debug!("create_physical_plan: {}", &logical_plan);
        match logical_plan {
            LogicalPlan::Extension(extension) => {
                let Some(node) = extension.node.as_any().downcast_ref::<UpsertNode>()
                else {
                    return self
                        .default_planner
                        .create_physical_plan(logical_plan, session_state)
                        .await;
                };
                let input = self
                    .create_physical_plan(&node.input, session_state)
                    .await?;
                let input_schema = node.input.schema();
                let where_expr = self.create_physical_expr(
                    &node.where_expr,
                    input_schema,
                    session_state,
                    &PhysicalPlanningContext::default(),
                )?;
                let assignments = node
                    .assignments
                    .iter()
                    .map(|assignment| {
                        assignment
                            .as_ref()
                            .map(|expression| {
                                self.create_physical_expr(
                                    expression,
                                    input_schema,
                                    session_state,
                                    &PhysicalPlanningContext::default(),
                                )
                            })
                            .transpose()
                    })
                    .collect::<DFResult<Vec<_>>>()?;
                let exec = UpsertExec::try_new(
                    input,
                    Arc::new(node.output_schema.as_arrow().clone()),
                    node.output_columns.clone(),
                    node.key_columns.clone(),
                    node.order_column,
                    node.old_columns.clone(),
                    node.new_columns.clone(),
                    node.matched_column,
                    node.not_null_columns.clone(),
                    where_expr,
                    assignments,
                    node.table_name.clone(),
                    node.mode,
                )?;
                Ok(Arc::new(exec))
            }
            LogicalPlan::Filter(filter) => {
                debug!("filter: {}", &filter.predicate);
                let physical_input = self
                    .create_physical_plan(&filter.input, session_state)
                    .await?;
                let input_schema = physical_input.as_ref().schema();
                let input_dfschema = filter.input.schema();
                debug!("input_schema: {}", &input_schema);
                debug!("input_dfschema: {}", &input_dfschema);

                // Text search: the logical predicate keeps the user-facing
                // 2-argument `text_match`; here the table provider is
                // available, so it is rewritten to the table's configured
                // analyzer before physical evaluation.
                let predicate = crate::udf::text_search_marker::configure_predicate(
                    &filter.predicate,
                    &filter.input,
                    session_state,
                )
                .await?;
                let runtime_expr = self.create_physical_expr(
                    &predicate,
                    input_dfschema,
                    session_state,
                    &PhysicalPlanningContext::default(),
                )?;
                Ok(Arc::new(FilterExec::try_new(runtime_expr, physical_input)?))
            }
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op: WriteOp::Insert(insert_op),
                input,
                ..
            }) => {
                debug!("insert into: {}, {}", &table_name, &input);
                // LakeSoul tables go through the native sink below. An ADBC
                // foreign table gets its input planned here and then its own
                // `insert_into`; do not hand the whole DML plan to DataFusion's
                // physical optimizer, which would remove the hash repartition
                // that makes the write stage a worker stage. Other writable
                // providers use the standard DataFusion DML path.
                if let Some(provider) = federation_table_source(target) {
                    let physical_input =
                        self.create_physical_plan(input, session_state).await?;
                    return provider
                        .insert_into(session_state, physical_input, *insert_op)
                        .await;
                }
                if lake_soul_table_source(target).is_none() {
                    return self
                        .default_planner
                        .create_physical_plan(logical_plan, session_state)
                        .await;
                }
                // The namespace is the one the catalog resolved while planning,
                // not the one written in the statement: a PostgreSQL front end
                // addresses `public.t` and a bare `t` through its own catalog,
                // and the DML node's table name keeps the SQL spelling.
                // Re-read the published definition at Execute so a prepared
                // statement sees a peer's ALTER; a transaction block's pending
                // provider is used as-is until COMMIT.
                let source_provider =
                    lake_soul_table_source(target).expect("checked above");
                let provider_options =
                    LakeSoulProviderOptions::from_session(session_state);
                // A statement prepared before a peer's ALTER must bind the
                // latest published definition at Execute, as PostgreSQL
                // replans it. A transaction block's pending definition is the
                // exception: its provider is authoritative until COMMIT.
                let source_info = source_provider.table_info();
                let table_info = if source_provider.is_pending_definition() {
                    source_info
                } else {
                    let namespace = source_info.table_namespace.clone();
                    // `table_name` keeps the SQL spelling. Resolve the
                    // published row by the schema the catalog actually picked:
                    // a bare name is `public`, while `marts.t` must not fall
                    // back to the same-named public table.
                    let schema = lakesoul_metadata::pg_schema_of(source_info.as_ref());
                    let name = table_name.table();
                    match source_provider
                        .metadata_client()
                        .get_table_info_by_schema_and_table_name(name, &namespace, schema)
                        .await
                    {
                        Ok(Some(info)) => Arc::new(info),
                        Ok(None) => {
                            return Err(DataFusionError::External(Box::new(
                                lakesoul_metadata::LakeSoulMetaDataError::NotFound(
                                    format!("Table '{name}' in '{namespace}' not found"),
                                ),
                            )));
                        }
                        Err(error) => {
                            return Err(DataFusionError::External(Box::new(error)));
                        }
                    }
                };
                match source_provider
                    .with_table_info(provider_options, table_info)
                    .await
                {
                    Ok(provider) => {
                        let primary_keys = provider.primary_key_columns().to_vec();
                        let range_partitions =
                            provider.range_partition_columns().to_vec();
                        let physical_input =
                            self.create_physical_plan(input, session_state).await?;

                        if primary_keys.is_empty()
                            && provider
                                .schema()
                                .as_ref()
                                .logically_equivalent_names_and_types(
                                    input.schema().as_arrow(),
                                )
                                .is_err()
                        {
                            return Err(DataFusionError::Plan(
                                // Return an error if schema of the input query does not match with the table schema.
                                "Inserting query must have the same schema with the table.".to_string(),
                            ));
                        }

                        // A keyed table - one with primary keys, or with range
                        // partitions - needs its input shaped before the write:
                        // rows of one key must reach a single write task.
                        let keyed_write =
                            !primary_keys.is_empty() || !range_partitions.is_empty();
                        // A block's pending definition is not in the
                        // metadata workers read, so keep its writes local
                        // until COMMIT publishes it.
                        let distributed_write = keyed_write
                            && !source_provider.is_pending_definition()
                            && crate::distributed::planner::distributed_writes_enabled(
                                session_state.config(),
                            );
                        let physical_input = if distributed_write {
                            // Distributed write: hash-shuffle the input on the
                            // primary keys (or the range columns when the table
                            // has none), so every write task sees a disjoint key
                            // set and a key can never be written by two tasks.
                            //
                            // The worker sorts its own share of the rows and lays
                            // them out in LakeSoul's buckets at run time; bucket
                            // numbering uses LakeSoul's hashing of range and
                            // primary-key columns, not the hash partition index of
                            // this node, so nothing here is labelled as a LakeSoul
                            // bucket. This also keeps the write plan serializable:
                            // a local global sort and the LakeSoul-specific
                            // range/hash wrapper have no wire form, while the
                            // standard hash `RepartitionExec` is the stage boundary
                            // the distributed planner turns into a network shuffle.
                            let input_dfschema = input.as_ref().schema();
                            let key_columns = if primary_keys.is_empty() {
                                range_partitions.as_slice()
                            } else {
                                primary_keys.as_slice()
                            };
                            let key_expr = column_names_to_physical_expr(
                                key_columns,
                                input_dfschema,
                                session_state,
                            )
                            .map_err(|report| {
                                DataFusionError::External(report.into_boxed_error())
                            })?;
                            let shuffle_partitions =
                                session_state.config().target_partitions().max(1);
                            Arc::new(RepartitionExec::try_new(
                                physical_input,
                                Partitioning::Hash(key_expr, shuffle_partitions),
                            )?)
                        } else if keyed_write {
                            let _input_schema = physical_input.schema();
                            let input_dfschema = input.as_ref().schema();
                            let sort_expr = column_names_to_physical_sort_expr(
                                [range_partitions.clone(), primary_keys.clone()]
                                    .concat()
                                    .as_slice(),
                                input_dfschema,
                                session_state,
                            )
                            .map_err(|report| {
                                DataFusionError::External(report.into_boxed_error())
                            })?;
                            let hash_partitioning_expr = column_names_to_physical_expr(
                                primary_keys.as_slice(),
                                input_dfschema,
                                session_state,
                            )
                            .map_err(|report| {
                                DataFusionError::External(report.into_boxed_error())
                            })?;

                            let hash_partitioning = Partitioning::Hash(
                                hash_partitioning_expr,
                                provider.hash_bucket_num(),
                            );
                            let range_partitioning_expr = column_names_to_physical_expr(
                                range_partitions.as_slice(),
                                input_dfschema,
                                session_state,
                            )
                            .map_err(|report| {
                                DataFusionError::External(report.into_boxed_error())
                            })?;
                            // The partitioning writer appends batches to the
                            // range/bucket files in encounter order and never
                            // sorts again, so it needs a single stream ordered by
                            // `range_partitions + primary_keys` *globally*. This
                            // wrapper runs after the input plan was already
                            // optimized and the DML plan is never optimized again,
                            // so the ordering has to be built here without losing
                            // what the input already provides:
                            // - a single-partition input is sorted in place;
                            //   `SortExec` passes input through untouched at
                            //   runtime when it already satisfies the ordering, so
                            //   wrapping a CoalescePartitionsExec around it first
                            //   (which clears the ordering metadata) would force
                            //   an ordered input such as
                            //   `INSERT ... SELECT ... ORDER BY pk` through another
                            //   blocking sort;
                            // - a multi-partition input sorts every partition and
                            //   merges the sorted streams: a plain `SortExec` over
                            //   several partitions only reads the first one, and
                            //   coalescing first would funnel every row of the
                            //   insert through a single blocking sorter, since the
                            //   per-partition-sort + merge rewrite of the physical
                            //   optimizer never runs on this plan.
                            let ordering = LexOrdering::new(sort_expr)
                                .ok_or(DataFusionError::Plan("empty sort expr".into()))?;
                            let sorted_input: Arc<dyn ExecutionPlan> =
                                if physical_input.output_partitioning().partition_count()
                                    <= 1
                                {
                                    Arc::new(SortExec::new(ordering, physical_input))
                                } else {
                                    let per_partition = Arc::new(
                                        SortExec::new(ordering.clone(), physical_input)
                                            .with_preserve_partitioning(true),
                                    );
                                    Arc::new(SortPreservingMergeExec::new(
                                        ordering,
                                        per_partition,
                                    ))
                                };
                            let sort_exec = sorted_input;
                            Arc::new(
                                RepartitionByRangeAndHashExec::try_new(
                                    sort_exec,
                                    range_partitioning_expr,
                                    hash_partitioning,
                                    ExecutionPlanMetricsSet::new(),
                                )
                                .map_err(|report| {
                                    DataFusionError::External(report.into_boxed_error())
                                })?,
                            )
                        } else {
                            physical_input
                        };

                        provider
                            .insert_into(session_state, physical_input, *insert_op)
                            .await
                    }
                    Err(report) => return Err(report.into_boxed_error().into()),
                }
            }
            LogicalPlan::Statement(statement) => {
                // DataFusion is a read-only query engine, but also a library, so consumers may implement this
                let name = statement.name();

                Err(DataFusionError::NotImplemented(format!(
                    "Unsupported logical plan: Statement({name})"
                )))
            }
            _ => {
                self.default_planner
                    .create_physical_plan(logical_plan, session_state)
                    .await
            }
        }
    }

    /// Create a physical expression from a logical expression
    /// suitable for evaluation
    ///
    /// `expr`: the expression to convert
    ///
    /// `input_dfschema`: the logical plan schema for evaluating `expr`
    ///
    /// `input_schema`: the physical schema for evaluating `expr`
    fn create_physical_expr(
        &self,
        expr: &Expr,
        input_dfschema: &DFSchema,
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        debug!("create_physical_expr: {}", &expr);
        create_physical_expr(
            expr,
            input_dfschema,
            session_state.execution_props(),
            planning_ctx,
        )
    }
}
