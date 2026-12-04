// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL integer arithmetic that raises on overflow.
//!
//! PostgreSQL's integer `+`, `-`, `*` and unary `-` fail with
//! `numeric_value_out_of_range` (`22003`) when the result does not fit the
//! type. DataFusion plans them with wrapping kernels: its physical
//! `BinaryExpr` has a `fail_on_overflow` flag that the planner never sets and
//! offers no hook to set, so a statement silently computes, returns or writes
//! a wrapped value.
//!
//! [`CheckedIntegerArithmetic`] runs after type coercion, when both operands
//! of an integer operator already share one type, and replaces those
//! operators with immutable UDFs over Arrow's checked kernels. An overflow
//! then surfaces as `ArrowError::ArithmeticOverflow`, which the PostgreSQL
//! front end reports as `22003`. Each rewritten expression keeps its output
//! name, so result columns are unchanged. Floats, decimals, dates and
//! intervals are left alone, as is anything whose operand types cannot be
//! resolved.
//!
//! A constant such as `9223372036854775807 + 1` is not folded at plan time:
//! the simplifier keeps an expression whose evaluation fails, so the overflow
//! is raised when the statement runs.

use std::sync::Arc;

use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue, internal_err, plan_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr_common::datum::apply;

/// Checked integer addition.
pub const CHECKED_ADD: &str = "lakesoul_checked_add";
/// Checked integer subtraction.
pub const CHECKED_SUB: &str = "lakesoul_checked_sub";
/// Checked integer multiplication.
pub const CHECKED_MUL: &str = "lakesoul_checked_mul";
/// Checked integer negation.
pub const CHECKED_NEG: &str = "lakesoul_checked_neg";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Add,
    Sub,
    Mul,
    Neg,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Self::Add => CHECKED_ADD,
            Self::Sub => CHECKED_SUB,
            Self::Mul => CHECKED_MUL,
            Self::Neg => CHECKED_NEG,
        }
    }

    fn arity(self) -> usize {
        match self {
            Self::Neg => 1,
            _ => 2,
        }
    }
}

/// One checked integer operator. Its operands share an integer type, which
/// is also the result type, as for the operator it replaces.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CheckedArithmetic {
    op: Op,
    signature: Signature,
}

impl CheckedArithmetic {
    fn new(op: Op) -> Self {
        Self {
            op,
            signature: Signature::any(op.arity(), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CheckedArithmetic {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.result_type(arg_types)
    }

    /// Nullable exactly when an operand is, like the replaced operator.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            self.result_type(&types)?,
            nullable,
        )))
    }

    /// A scalar operand reaches the kernel as an Arrow `Scalar`, as it does
    /// for DataFusion's own operators, so the literal in `col + 1` is not
    /// broadcast to a batch-sized array for every batch.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match (self.op, args.args.as_slice()) {
            (Op::Add, [left, right]) => apply(left, right, numeric::add),
            (Op::Sub, [left, right]) => apply(left, right, numeric::sub),
            (Op::Mul, [left, right]) => apply(left, right, numeric::mul),
            (Op::Neg, [ColumnarValue::Array(operand)]) => {
                Ok(ColumnarValue::Array(numeric::neg(operand.as_ref())?))
            }
            (Op::Neg, [ColumnarValue::Scalar(operand)]) => {
                let negated = numeric::neg(operand.to_array()?.as_ref())?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &negated, 0,
                )?))
            }
            _ => internal_err!("{} takes {} arguments", self.name(), self.op.arity()),
        }
    }
}

impl CheckedArithmetic {
    /// The one integer type all operands share, which is also the result
    /// type. The rewrite only builds such calls; a direct call in SQL with
    /// other operands is refused when it is planned instead of failing in
    /// the kernel.
    fn result_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [first, rest @ ..]
                if types.len() == self.op.arity()
                    && first.is_integer()
                    && rest.iter().all(|other| other == first) =>
            {
                Ok(first.clone())
            }
            _ => plan_err!(
                "{} takes {} operand(s) of one integer type, got ({})",
                self.name(),
                self.op.arity(),
                types
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

/// The checked arithmetic UDFs. A session that plans or decodes rewritten
/// expressions (the coordinator and every worker) must register them.
pub fn udfs() -> Vec<Arc<ScalarUDF>> {
    [Op::Add, Op::Sub, Op::Mul, Op::Neg]
        .into_iter()
        .map(|op| Arc::new(ScalarUDF::new_from_impl(CheckedArithmetic::new(op))))
        .collect()
}

/// Whether `expr` calls one of the checked arithmetic UDFs. A remote SQL
/// database does not know them, so such an expression must not be pushed
/// down to it.
pub fn contains_checked_arithmetic(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarFunction(function)
                if [CHECKED_ADD, CHECKED_SUB, CHECKED_MUL, CHECKED_NEG]
                    .contains(&function.func.name())
        ))
    })
    .expect("the visitor never fails")
}

/// Replaces integer `+`, `-`, `*` and unary `-` with the checked UDFs; see
/// the module documentation.
#[derive(Debug, Default)]
pub struct CheckedIntegerArithmetic;

impl AnalyzerRule for CheckedIntegerArithmetic {
    fn name(&self) -> &str {
        "lakesoul_checked_integer_arithmetic"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let udfs = udfs();
        plan.transform_up_with_subqueries(|plan| rewrite_plan(plan, &udfs))
            .map(|transformed| transformed.data)
    }
}

fn rewrite_plan(
    plan: LogicalPlan,
    udfs: &[Arc<ScalarUDF>],
) -> Result<Transformed<LogicalPlan>> {
    // The schema every expression of this node can reference, as type
    // coercion builds it.
    let mut schema = merge_schema(&plan.inputs());
    if let LogicalPlan::TableScan(scan) = &plan {
        schema.merge(&DFSchema::try_from_qualified_schema(
            scan.table_name.clone(),
            &scan.source.schema(),
        )?);
    }
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        expr.transform_up(|expr| rewrite_expr(expr, &schema, udfs))
            .map(|transformed| transformed.update_data(|expr| name.restore(expr)))
    })
}

fn rewrite_expr(
    expr: Expr,
    schema: &DFSchema,
    udfs: &[Arc<ScalarUDF>],
) -> Result<Transformed<Expr>> {
    let integer = |expr: &Expr| expr.get_type(schema).ok().filter(DataType::is_integer);
    let call = |op: Op, args: Vec<Expr>| {
        let udf = udfs
            .iter()
            .find(|udf| udf.name() == op.name())
            .expect("every checked operator has a UDF");
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(udf), args))
    };
    match expr {
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            ) =>
        {
            let left = integer(&binary.left);
            if left.is_none() || left != integer(&binary.right) {
                return Ok(Transformed::no(Expr::BinaryExpr(binary)));
            }
            let op = match binary.op {
                Operator::Plus => Op::Add,
                Operator::Minus => Op::Sub,
                _ => Op::Mul,
            };
            Ok(Transformed::yes(call(
                op,
                vec![*binary.left, *binary.right],
            )))
        }
        Expr::Negative(operand) if integer(&operand).is_some() => {
            Ok(Transformed::yes(call(Op::Neg, vec![*operand])))
        }
        expr => Ok(Transformed::no(expr)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int16Array, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::error::ArrowError;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::DataFusionError;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    /// A session over one table, with or without the checked rewrite.
    fn session(checked: bool) -> SessionContext {
        let mut rules = datafusion::optimizer::analyzer::Analyzer::new().rules;
        if checked {
            rules.push(Arc::new(CheckedIntegerArithmetic));
        }
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new())
            .with_default_features()
            .with_analyzer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        for udf in udfs() {
            ctx.register_udf((*udf).clone());
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("big", DataType::Int64, false),
            Field::new("small", DataType::Int16, true),
            Field::new("int", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![i64::MAX, 1])),
                Arc::new(Int16Array::from(vec![Some(i16::MAX), None])),
                Arc::new(Int32Array::from(vec![Some(100_000), Some(-2)])),
            ],
        )
        .unwrap();
        ctx.register_batch("t", batch).unwrap();
        ctx
    }

    fn context() -> SessionContext {
        session(true)
    }

    fn overflowed(error: &DataFusionError) -> bool {
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(current) = source {
            if matches!(
                current.downcast_ref::<ArrowError>(),
                Some(ArrowError::ArithmeticOverflow(_))
            ) {
                return true;
            }
            source = current.source();
        }
        false
    }

    async fn run(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        ctx.sql(sql).await?.collect().await
    }

    #[tokio::test]
    async fn integer_overflow_raises_instead_of_wrapping() {
        let ctx = context();
        for sql in [
            "SELECT big + 1 FROM t",
            "SELECT big * 2 FROM t",
            "SELECT -big - 2 FROM t",
            "SELECT small + small FROM t",
            "SELECT int * int FROM t",
            "SELECT -(big - 1 - 9223372036854775807 - 1) FROM t WHERE big = 1",
            "SELECT 9223372036854775807 + big FROM t WHERE big = 1",
            "SELECT count(*) FROM t WHERE big + big > 0",
        ] {
            let error = run(&ctx, sql).await.expect_err(sql);
            assert!(overflowed(&error), "{sql}: {error}");
        }
    }

    #[tokio::test]
    async fn in_range_arithmetic_keeps_values_names_and_nullability() {
        let sql =
            "SELECT big - 1, small + 1, int * 3, -int, big + small FROM t WHERE big = 1";
        let checked = run(&context(), sql).await.unwrap();
        let wrapping = run(&session(false), sql).await.unwrap();
        // Same output names, types and nullability as the plain operators,
        // and the same values while nothing overflows.
        assert_eq!(checked[0].schema(), wrapping[0].schema());
        assert_eq!(checked, wrapping);
        let plan = context()
            .sql(sql)
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let mut calls = 0;
        plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                calls += usize::from(contains_checked_arithmetic(expr));
                Ok(TreeNodeRecursion::Continue)
            })
        })
        .unwrap();
        assert!(calls >= 5, "every integer operator is checked: {plan}");
    }

    fn invoke(op: Op, args: Vec<ColumnarValue>) -> Result<ColumnarValue> {
        let udf = CheckedArithmetic::new(op);
        let number_rows = args
            .iter()
            .find_map(|arg| match arg {
                ColumnarValue::Array(array) => Some(array.len()),
                ColumnarValue::Scalar(_) => None,
            })
            .unwrap_or(1);
        let arg_fields = args
            .iter()
            .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
            .collect::<Vec<_>>();
        let return_field = Arc::new(Field::new(
            udf.name(),
            arg_fields[0].data_type().clone(),
            true,
        ));
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    #[test]
    fn scalar_operands_are_not_broadcast() {
        let column = || {
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![Some(1), None, Some(5)])))
        };
        let scalar = |value: i64| ColumnarValue::Scalar(ScalarValue::Int64(Some(value)));
        let values = |value: ColumnarValue| match value {
            ColumnarValue::Array(array) => array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            ColumnarValue::Scalar(scalar) => panic!("expected an array, got {scalar}"),
        };

        // A column with a scalar on either side keeps the operand order.
        let sum = invoke(Op::Add, vec![column(), scalar(10)]).unwrap();
        assert_eq!(values(sum), [Some(11), None, Some(15)]);
        let difference = invoke(Op::Sub, vec![scalar(10), column()]).unwrap();
        assert_eq!(values(difference), [Some(9), None, Some(5)]);
        let product = invoke(Op::Mul, vec![column(), scalar(-3)]).unwrap();
        assert_eq!(values(product), [Some(-3), None, Some(-15)]);
        let negated = invoke(Op::Neg, vec![column()]).unwrap();
        assert_eq!(values(negated), [Some(-1), None, Some(-5)]);

        // Scalars in, scalar out.
        let scalar_sum = invoke(Op::Add, vec![scalar(2), scalar(3)]).unwrap();
        assert!(matches!(
            scalar_sum,
            ColumnarValue::Scalar(ScalarValue::Int64(Some(5)))
        ));
        let scalar_negated = invoke(Op::Neg, vec![scalar(7)]).unwrap();
        assert!(matches!(
            scalar_negated,
            ColumnarValue::Scalar(ScalarValue::Int64(Some(-7)))
        ));

        // A scalar operand still overflows through the checked kernel.
        for (op, args) in [
            (Op::Add, vec![column(), scalar(i64::MAX)]),
            (Op::Sub, vec![scalar(i64::MIN), column()]),
            (Op::Mul, vec![scalar(i64::MAX), scalar(2)]),
            (Op::Neg, vec![scalar(i64::MIN)]),
        ] {
            let error = invoke(op, args).expect_err(op.name());
            assert!(overflowed(&error), "{}: {error}", op.name());
        }
    }

    #[tokio::test]
    async fn direct_calls_need_one_integer_type() {
        let ctx = context();
        for sql in [
            "SELECT lakesoul_checked_add('a', 1)",
            "SELECT lakesoul_checked_sub(int, big) FROM t",
            "SELECT lakesoul_checked_mul(CAST(big AS DOUBLE), 2.0) FROM t",
            "SELECT lakesoul_checked_neg(CAST(int AS DECIMAL(10, 2))) FROM t",
        ] {
            // Refused while planning, before anything runs.
            let error = ctx.sql(sql).await.expect_err(sql);
            assert!(
                error.to_string().contains("of one integer type"),
                "{sql}: {error}"
            );
        }
        let batches = run(
            &ctx,
            "SELECT lakesoul_checked_add(big, big) FROM t WHERE big = 1",
        )
        .await
        .unwrap();
        let sums = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(sums.values(), &[2]);
    }

    #[tokio::test]
    async fn floats_and_decimals_are_left_alone() {
        let ctx = context();
        let plan = ctx
            .sql("SELECT CAST(big AS DOUBLE) * 2, CAST(int AS DECIMAL(10, 2)) + 1 FROM t")
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let mut found = false;
        plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                found |= contains_checked_arithmetic(expr);
                Ok(TreeNodeRecursion::Continue)
            })
        })
        .unwrap();
        assert!(!found, "{plan}");
    }
}
