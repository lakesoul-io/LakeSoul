// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::logical_plan::builder::LogicalPlanBuilder;
use datafusion::logical_expr::{Expr, LogicalPlan, Values, col, lit};
use lakesoul_datafusion::pg_plan::cast_values_to_declared_types;

fn values(fields: Vec<Field>, row: Vec<Expr>) -> Result<LogicalPlan> {
    let fields = fields
        .into_iter()
        .map(|field| (None, Arc::new(field)))
        .collect();
    Ok(LogicalPlan::Values(Values {
        schema: Arc::new(DFSchema::new_with_metadata(
            fields,
            datafusion::arrow::datatypes::Metadata::default(),
        )?),
        values: vec![row],
    }))
}

#[test]
fn insert_source_projection_accepts_null_values() -> Result<()> {
    let input = values(
        vec![Field::new("column1", DataType::Int64, false)],
        vec![lit(ScalarValue::Int64(None))],
    )?;
    let plan = LogicalPlanBuilder::from(input)
        .project([col("column1").alias("id")])?
        .build()?;
    let LogicalPlan::Projection(projection) = cast_values_to_declared_types(plan)? else {
        panic!("expected INSERT source projection");
    };
    assert!(projection.input.schema().field(0).is_nullable());
    assert!(projection.schema.field(0).is_nullable());
    Ok(())
}

#[test]
fn list_metadata_cast_accepts_nulls_without_losing_element_metadata() -> Result<()> {
    let element = Field::new_list_field(DataType::Utf8, true).with_metadata(
        datafusion::arrow::datatypes::Metadata::new().with("pg.typmod", "14"),
    );
    let array = Field::new("column2", DataType::List(Arc::new(element)), false);
    let input = values(
        vec![Field::new("column1", DataType::Int64, false), array.clone()],
        vec![lit(ScalarValue::Int64(None)), lit(ScalarValue::Null)],
    )?;
    let LogicalPlan::Projection(projection) = cast_values_to_declared_types(input)?
    else {
        panic!("expected list metadata restoration projection");
    };
    assert!(projection.schema.field(0).is_nullable());
    let DataType::List(element) = projection.input.schema().field(1).data_type() else {
        panic!("expected a physical list column");
    };
    assert!(element.metadata().is_empty());
    let Expr::Alias(alias) = &projection.expr[1] else {
        panic!("expected named array column");
    };
    let Expr::Cast(cast) = alias.expr.as_ref() else {
        panic!("expected list metadata restoration cast");
    };
    let expected = array.with_nullable(true);
    assert_eq!(cast.field.as_ref(), &expected);
    assert_eq!(projection.schema.field(1).as_ref(), &expected);
    Ok(())
}

#[test]
fn union_propagates_nullability_before_type_coercion() -> Result<()> {
    let left = LogicalPlanBuilder::empty(true)
        .project([lit(1_i32).alias("column1")])?
        .build()?;
    let right = values(
        vec![Field::new("column1", DataType::Int64, false)],
        vec![lit(ScalarValue::Int64(None))],
    )?;
    let plan = LogicalPlanBuilder::from(left)
        .union(right)?
        .project([col("column1").alias("id")])?
        .build()?;
    let LogicalPlan::Projection(projection) = cast_values_to_declared_types(plan)? else {
        panic!("expected projection over UNION");
    };
    let field = projection.input.schema().field(0);
    assert!(field.is_nullable());
    // DataFusion 56 resolves the common union type; int4 with int8 widens to
    // int8 as PostgreSQL does.
    assert_eq!(field.data_type(), &DataType::Int64);
    assert!(projection.schema.field(0).is_nullable());
    Ok(())
}
