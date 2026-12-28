// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL array subscripts (`array[index]`).
//!
//! DataFusion plans a subscript as `array_element`, or as `nth_value` when the
//! array is an `array_agg` call. Both differ from PostgreSQL in ways this
//! planner closes:
//!
//! * the result loses the element's semantic type, so a `uuid[]` or `jsonb[]`
//!   element was reported to the client as `text`;
//! * a negative index counts from the end. LakeSoul arrays start at 1, so
//!   PostgreSQL returns NULL for every index below that;
//! * an index parameter without a declared type stays untyped. PostgreSQL
//!   resolves it to `integer`;
//! * `nth_value` accepts only a non-zero literal index and ignores `DISTINCT`,
//!   so it is used only where it agrees with the subscript.
//!
//! Only built-in functions are used, because a subscript can run in a
//! distributed worker stage, which does not know this endpoint's functions.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::Result as DFResult;
use datafusion::functions::core::expr_fn::greatest;
use datafusion::functions_aggregate::nth_value::nth_value_udaf;
use datafusion::functions_nested::expr_fn::array_element;
use datafusion::logical_expr::expr::{AggregateFunction, Cast};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawFieldAccessExpr};
use datafusion::logical_expr::{Expr, ExprSchemable, GetFieldAccess, lit};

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
        let DataType::List(element) = expr.get_type(schema)? else {
            return Ok(PlannerResult::Original(RawFieldAccessExpr {
                field_access: GetFieldAccess::ListIndex { key },
                expr,
            }));
        };
        // `array_agg` drops its input's metadata from the list it returns.
        let element = match &expr {
            Expr::AggregateFunction(call) if is_array_agg(call) => {
                call.params.args[0].to_field(schema)?.1
            }
            _ => element,
        };
        let value = match expr {
            Expr::AggregateFunction(call) if is_nth_value(&call, &key) => {
                nth_value(call, *key)
            }
            expr => array_element(expr, one_based_index(*key)),
        };
        Ok(PlannerResult::Planned(with_element_type(value, &element)))
    }
}

fn is_array_agg(call: &AggregateFunction) -> bool {
    call.func.name() == "array_agg" && call.params.args.len() == 1
}

/// Whether `call[index]` equals `nth_value`, which keeps only the first
/// `index` values instead of the whole array. `nth_value` counts a negative
/// index from the end, rejects zero, NULL and non-literal indexes, and ignores
/// `DISTINCT` and the null treatment.
fn is_nth_value(call: &AggregateFunction, index: &Expr) -> bool {
    is_array_agg(call)
        && !call.params.distinct
        && call.params.null_treatment.is_none()
        && is_positive_literal(index)
}

/// `call[index]` as an aggregate; see [`is_nth_value`].
fn nth_value(mut call: AggregateFunction, index: Expr) -> Expr {
    call.func = nth_value_udaf();
    call.params.args.push(index);
    Expr::AggregateFunction(call)
}

fn is_positive_literal(index: &Expr) -> bool {
    matches!(index, Expr::Literal(ScalarValue::Int64(Some(index)), _) if *index > 0)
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
    if is_positive_literal(&index) {
        return index;
    }
    greatest(vec![index, lit(0)])
}

/// Mark `value` with the semantic type the array declares for its elements.
///
/// Every type marker is kept, because `json`, `jsonb` and `vector` do not use
/// `pg.type`. An aggregated column can also carry unrelated metadata, such as
/// its comment, which does not belong to the element.
fn with_element_type(value: Expr, element: &Field) -> Expr {
    let metadata: HashMap<_, _> = element
        .metadata()
        .iter()
        .filter(|(key, _)| key.starts_with("pg.") || key.starts_with("ARROW:extension:"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if metadata.is_empty() {
        return value;
    }
    let field = Field::new("", element.data_type().clone(), true).with_metadata(metadata);
    Expr::Cast(Cast::new_from_field(Box::new(value), Arc::new(field)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::RecordBatch;
    use datafusion::prelude::{DataFrame, SessionContext};
    use datafusion_postgres::arrow_pg::datatypes::arrow_schema_to_pg_fields;
    use datafusion_postgres::arrow_pg::encode_recordbatch;
    use datafusion_postgres::pgwire::api::portal::Format;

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

    /// The only value of a one-row, one-column result.
    fn scalar(batches: &[RecordBatch]) -> ScalarValue {
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!((rows, batches[0].num_columns()), (1, 1));
        ScalarValue::try_from_array(batches[0].column(0), 0).expect("value")
    }

    /// Type name, text value and binary value of every column of a one-row
    /// result, as a client receives them.
    async fn wire(frame: DataFrame) -> Vec<(String, String, Vec<u8>)> {
        let planned = Arc::clone(frame.schema().inner());
        let batches = frame.collect().await.expect("execute");
        assert_eq!((batches.len(), batches[0].num_rows()), (1, 1));
        let encode = |format: Format| {
            let fields =
                arrow_schema_to_pg_fields(&planned, &format, None).expect("fields");
            let row = encode_recordbatch(Arc::new(fields.clone()), batches[0].clone())
                .next()
                .expect("row")
                .expect("encode");
            let mut data = &row.data[..];
            fields
                .iter()
                .map(|field| {
                    let (length, rest) = data.split_at(4);
                    let length = i32::from_be_bytes(length.try_into().expect("length"));
                    let length = usize::try_from(length).expect("not NULL");
                    let (value, rest) = rest.split_at(length);
                    data = rest;
                    (field.datatype().name().to_string(), value.to_vec())
                })
                .collect::<Vec<_>>()
        };
        encode(Format::UnifiedText)
            .into_iter()
            .zip(encode(Format::UnifiedBinary))
            .map(|((name, text), (_, binary))| {
                (name, String::from_utf8(text).expect("text"), binary)
            })
            .collect()
    }

    const NUMBERS: &str = "(VALUES (3), (1), (NULL), (1)) t(x)";

    #[tokio::test]
    async fn an_aggregate_index_outside_the_array_is_null() {
        let context = context();
        for index in ["0", "-1", "5", "NULL", "NULL::int", "1 - 2"] {
            for order in ["", " ORDER BY x"] {
                let sql = format!("SELECT (array_agg(x{order}))[{index}] FROM {NUMBERS}");
                let value = scalar(&query(&context, &sql).await);
                assert_eq!(value, ScalarValue::Int64(None), "{sql}");
            }
        }
        let sql = format!("SELECT (array_agg(x))[1] FROM {NUMBERS} WHERE x > 9");
        assert!(scalar(&query(&context, &sql).await).is_null());
    }

    #[tokio::test]
    async fn an_aggregate_subscript_follows_the_aggregate_order() {
        let context = context();
        // `nth_value` keeps only the values up to the index, but is not
        // equivalent for every call.
        for (call, plan, expected) in [
            ("(array_agg(x ORDER BY x))[3]", "nth_value", Some(3)),
            ("(array_agg(x ORDER BY x))[4]", "nth_value", None),
            ("(array_agg(x ORDER BY x DESC))[2]", "nth_value", Some(3)),
            ("(array_agg(x ORDER BY x))[1 + 2]", "array_agg", Some(3)),
            (
                "(array_agg(DISTINCT x ORDER BY x))[2]",
                "array_agg",
                Some(3),
            ),
        ] {
            let sql = format!("SELECT {call} FROM {NUMBERS}");
            let frame = context.sql(&sql).await.expect("plan");
            let text = frame.logical_plan().display_indent().to_string();
            assert!(text.contains(&format!("{plan}(")), "{sql}: {text}");
            let value = scalar(&frame.collect().await.expect("execute"));
            assert_eq!(value, ScalarValue::Int64(expected), "{sql}");
        }
    }

    #[tokio::test]
    async fn an_aggregate_index_can_vary_by_group() {
        let batches = query(
            &context(),
            "SELECT (array_agg(x ORDER BY x DESC))[g] AS x \
             FROM (VALUES (1, 10), (1, 20), (2, 30), (2, 40), (-1, 50)) t(g, x) \
             GROUP BY g ORDER BY g",
        )
        .await;
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .map(|row| ScalarValue::try_from_array(batch.column(0), row))
            })
            .collect::<DFResult<_>>()
            .expect("values");
        assert_eq!(values, [None, Some(20), Some(30)].map(ScalarValue::Int64));
    }

    #[tokio::test]
    async fn an_aggregate_index_parameter_is_an_integer() {
        let context = context();
        let sql = format!("SELECT (array_agg(x ORDER BY x))[$1] FROM {NUMBERS}");
        let frame = context.sql(&sql).await.expect("plan");
        let types = frame.logical_plan().get_parameter_types().expect("types");
        assert_eq!(types.get("$1"), Some(&Some(DataType::Int32)));
        for (index, expected) in [
            (Some(3), Some(3)),
            (Some(0), None),
            (Some(-1), None),
            (None, None),
        ] {
            let batches = frame
                .clone()
                .with_param_values(vec![ScalarValue::Int32(index)])
                .expect("bind")
                .collect()
                .await
                .expect("execute");
            let value = scalar(&batches);
            assert_eq!(value, ScalarValue::Int64(expected), "index {index:?}");
        }
    }

    const ID: &str = "11111111-2222-3333-4444-555555555555";

    /// What a client receives for one `json`, `jsonb`, `vector`, `uuid`,
    /// `varchar` and `text` value.
    fn typed_values() -> Vec<(String, String, Vec<u8>)> {
        let json = r#"{"a":1}"#;
        let vector = [&[0, 2, 0, 0][..], &1f32.to_be_bytes(), &2f32.to_be_bytes()];
        let id = ID.replace('-', "");
        let id = (0..16).map(|i| u8::from_str_radix(&id[2 * i..2 * i + 2], 16));
        vec![
            ("json", json, json.as_bytes().to_vec()),
            ("jsonb", json, [b"\x01", json.as_bytes()].concat()),
            ("vector", "[1,2]", vector.concat()),
            ("uuid", ID, id.collect::<Result<_, _>>().expect("uuid")),
            ("varchar", "wxyz", b"wxyz".to_vec()),
            ("text", "t", b"t".to_vec()),
        ]
        .into_iter()
        .map(|(name, text, binary)| (name.to_string(), text.to_string(), binary))
        .collect()
    }

    #[tokio::test]
    async fn an_element_reaches_the_client_with_its_type() {
        let sql = format!(
            r#"SELECT (ARRAY['{{"a":1}}']::json[])[1] AS j,
                      (ARRAY['{{"a":1}}']::jsonb[])[1] AS b,
                      (ARRAY[ARRAY[1.0, 2.0]]::vector[])[1] AS e,
                      (ARRAY['{ID}']::uuid[])[1] AS u,
                      (ARRAY['wxyz']::varchar(4)[])[1] AS v,
                      (ARRAY['t']::text[])[1] AS t"#
        );
        let frame = context().sql(&sql).await.expect("plan");
        assert_eq!(wire(frame).await, typed_values());
    }

    #[tokio::test]
    async fn an_aggregated_element_reaches_the_client_with_its_type() {
        let context = context();
        // The first index is planned as `nth_value`, the second as `array_agg`.
        for index in ["2", "1 + 1"] {
            let columns = ["j", "b", "e", "u", "v", "t"]
                .map(|name| format!("(array_agg({name} ORDER BY id))[{index}] AS {name}"))
                .join(", ");
            let sql = format!(
                r#"SELECT {columns} FROM (
                       SELECT id, doc::json AS j, doc::jsonb AS b,
                              ARRAY[n, n + 1.0]::vector AS e, key::uuid AS u,
                              name::varchar(4) AS v, t
                       FROM (VALUES
                           (2, '{{"a":1}}', 1.0, '{ID}', 'wxyz', 't'),
                           (1, '{{}}', 7.0, '{ID}', 'a', 'a'),
                           (3, NULL, NULL, NULL, NULL, NULL)
                       ) r(id, doc, n, key, name, t)
                   ) s"#
            );
            let frame = context.sql(&sql).await.expect("plan");
            assert_eq!(wire(frame).await, typed_values(), "index {index}");
        }
    }

    #[test]
    fn only_type_metadata_is_copied_to_an_element() {
        let column = |metadata: &[(&str, &str)]| {
            Field::new("c", DataType::Utf8, true).with_metadata(
                metadata
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect::<HashMap<_, _>>(),
            )
        };
        let plain = column(&[("spark_comment", "a comment")]);
        assert_eq!(with_element_type(lit("a"), &plain), lit("a"));
        let typed = column(&[("spark_comment", "a comment"), (PG_TYPE_KEY, "uuid")]);
        let Expr::Cast(cast) = with_element_type(lit("a"), &typed) else {
            panic!("expected a cast");
        };
        assert_eq!(
            cast.field.metadata(),
            column(&[(PG_TYPE_KEY, "uuid")]).metadata()
        );
    }
}
