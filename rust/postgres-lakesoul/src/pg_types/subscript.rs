// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL array subscripts (`array[index]`).
//!
//! DataFusion plans a subscript as `array_element`, which differs from
//! PostgreSQL in three ways this planner closes:
//!
//! * the result loses the element's semantic type, so a `uuid[]` or
//!   `varchar[]` element was reported to the client as `text`;
//! * a negative index counts from the end. LakeSoul arrays start at 1, so
//!   PostgreSQL returns NULL for every index below that;
//! * an index parameter without a declared type stays untyped. PostgreSQL
//!   resolves it to `integer`.
//!
//! Only built-in functions are used, because a subscript can run in a
//! distributed worker stage, which does not know this endpoint's functions.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::Result as DFResult;
use datafusion::functions::core::expr_fn::greatest;
use datafusion::functions_nested::expr_fn::array_element;
use datafusion::logical_expr::expr::Cast;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawFieldAccessExpr};
use datafusion::logical_expr::{Expr, ExprSchemable, GetFieldAccess, lit};

use super::pg_type_name;

#[derive(Debug)]
pub(super) struct ArraySubscriptPlanner;

impl ExprPlanner for ArraySubscriptPlanner {
    fn plan_field_access(
        &self,
        access: RawFieldAccessExpr,
        schema: &DFSchema,
    ) -> DFResult<PlannerResult<RawFieldAccessExpr>> {
        let RawFieldAccessExpr { field_access, expr } = access;
        let GetFieldAccess::ListIndex { key } = field_access else {
            return Ok(PlannerResult::Original(RawFieldAccessExpr {
                field_access,
                expr,
            }));
        };
        // `array_agg(x)[n]` has its own DataFusion plan (`nth_value`).
        let element = match expr.get_type(schema)? {
            DataType::List(element) if !matches!(expr, Expr::AggregateFunction(_)) => {
                element
            }
            _ => {
                return Ok(PlannerResult::Original(RawFieldAccessExpr {
                    field_access: GetFieldAccess::ListIndex { key },
                    expr,
                }));
            }
        };
        let value = array_element(expr, one_based_index(*key));
        Ok(PlannerResult::Planned(with_element_type(value, &element)))
    }
}

/// `index` with every value below the first element mapped to 0, which
/// `array_element` answers with NULL. `index` is evaluated once.
fn one_based_index(index: Expr) -> Expr {
    let index = match index {
        Expr::Placeholder(mut placeholder) if placeholder.field.is_none() => {
            placeholder.field =
                Some(Arc::new(Field::new(&placeholder.id, DataType::Int32, true)));
            Expr::Placeholder(placeholder)
        }
        index => index,
    };
    if matches!(&index, Expr::Literal(ScalarValue::Int64(Some(index)), _) if *index > 0) {
        return index;
    }
    greatest(vec![index, lit(0)])
}

/// Mark `value` with the semantic type the array declares for its elements.
fn with_element_type(value: Expr, element: &Field) -> Expr {
    if pg_type_name(element).is_none() {
        return value;
    }
    let field = Field::new("", element.data_type().clone(), true)
        .with_metadata(element.metadata().clone());
    Expr::Cast(Cast::new_from_field(Box::new(value), Arc::new(field)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::RecordBatch;
    use datafusion::prelude::SessionContext;

    use super::super::{PG_TYPE_KEY, install, pg_type_name};
    use super::*;

    fn context() -> SessionContext {
        let context = SessionContext::new();
        install(&context).expect("install PostgreSQL types");
        context
    }

    async fn query(context: &SessionContext, sql: &str) -> Vec<RecordBatch> {
        context
            .sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute")
    }

    #[tokio::test]
    async fn an_index_outside_the_array_is_null() {
        let context = context();
        for index in ["0", "-1", "3", "NULL::int", "1 - 2"] {
            let batches =
                query(&context, &format!("SELECT (ARRAY['a', 'b'])[{index}]")).await;
            assert_eq!(batches[0].column(0).null_count(), 1, "index {index}");
        }
        let batches = query(&context, "SELECT (ARRAY['a', 'b'])[2]").await;
        assert_eq!(batches[0].column(0).null_count(), 0);
    }

    #[tokio::test]
    async fn an_element_keeps_its_declared_type() {
        let context = context();
        let frame = context
            .sql(
                "SELECT (ARRAY['11111111-2222-3333-4444-555555555555']::uuid[])[1] AS u, \
                        (ARRAY['x']::text[])[1] AS t",
            )
            .await
            .expect("plan");
        let fields = frame.schema().fields();
        assert_eq!(pg_type_name(&fields[0]), Some("uuid"));
        assert_ne!(
            fields[1].metadata().get(PG_TYPE_KEY).map(String::as_str),
            Some("uuid")
        );
    }

    #[tokio::test]
    async fn an_untyped_index_parameter_is_an_integer() {
        let frame = context()
            .sql("SELECT (ARRAY['a', 'b'])[$1]")
            .await
            .expect("plan");
        let types = frame.logical_plan().get_parameter_types().expect("types");
        assert_eq!(types.get("$1"), Some(&Some(DataType::Int32)));
    }

    #[tokio::test]
    async fn an_aggregate_subscript_keeps_its_own_plan() {
        let batches = query(
            &context(),
            "SELECT (array_agg(x ORDER BY x))[2] FROM (VALUES (3), (1), (2)) t(x)",
        )
        .await;
        let value = ScalarValue::try_from_array(batches[0].column(0), 0).expect("value");
        assert_eq!(value, ScalarValue::Int64(Some(2)));
    }
}
