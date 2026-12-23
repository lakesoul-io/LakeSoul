// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Differential oracle for the incremental executor.
//!
//! Every round appends a random batch of inserts/updates/deletes to the source,
//! runs `INSERT INTO mv <definition>` through the executor and then compares
//! the user-visible MV rows with the full definition query over the live source
//! rows.  Running the statement twice in a row also checks idempotence.

use std::sync::Arc;

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    BoolAggKind, ComputedAggArg, ComputedAggResult, DistinctAggKind, GroupingColumn,
    IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IVM_SOURCE_COLUMN, IvmRuntime,
    IvmSqlExecutor, IvmTableOptions, JoinKeyExprs, JoinOutputColumn, JoinSide,
    LookupChainColumn, LookupChainStep, MinMaxKind, MultiJoinColumn, PhysicalFormat,
    VarianceKind, WindowColumn, WindowFunction, WindowGroupSpec,
    approx_distinct_mv_schema_for, approx_percentile_mv_schema_for,
    array_agg_expr_mv_schema_for, array_agg_groups_mv_schema_for,
    array_agg_mv_schema_for, avg_mv_schema_for, bool_agg_groups_mv_schema_for,
    computed_agg_mv_schema_for, distinct_agg_groups_mv_schema_for,
    distinct_agg_mv_schema_for, grouping_sets_mv_schema_for, join_condition_column_name,
    join_key_expression_name, keyed_join_output_primary_keys, keyed_join_view_schema_for,
    keyed_join_view_schema_with_keys, left_aggregate_mv_schema_for,
    left_aggregate_mv_schema_with_outputs, left_join_view_schema_for,
    left_join_view_schema_with_keys, lookup_chain_mv_schema_for,
    lookup_chain_step_id_column, lookup_join_view_schema_for,
    median_groups_mv_schema_for, median_mv_schema_for, min_max_expr_mv_schema_for,
    min_max_groups_mv_schema_for, min_max_mv_schema_for, multi_agg_mv_schema_for,
    multi_join_mv_schema_for, multi_join_primary_keys, multi_window_mv_schema_for,
    nullable_join_key_schema, row_expr_mv_schema_for, row_mv_schema_for,
    semi_anti_mv_schema_for, string_agg_expr_mv_schema_for,
    string_agg_groups_mv_schema_for, string_agg_mv_schema_for,
    sum_count_groups_mv_schema_for, sum_count_mv_schema_for, sum_expr_mv_schema_for,
    top_k_mv_schema_for, union_all_mv_schema_for, union_distinct_mv_schema_for,
    union_output_schema_for, variance_groups_mv_schema_for, variance_mv_schema_for,
    wide_keyed_join_view_schema_for, wide_outer_join_view_schema_for,
    window_aggregate_mv_schema_for, window_columns_mv_schema_for,
    window_ranking_mv_schema_for, window_value_mv_schema_for,
};
use tempfile::tempdir;

const CHANGE_COLUMN: &str = "op";

/// A tiny deterministic PRNG so failures are reproducible.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    fn range(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

/// The default source schema with a nullable value column.
fn nullable_source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn batch(rows: &[(i64, String, Option<i64>, &str)], schema: &SchemaRef) -> RecordBatch {
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.1.as_str()),
            )),
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

/// One appended source row: `(key, group, value, change)`.
type SourceRow = (i64, String, Option<i64>, &'static str);

/// One random value; about a quarter of them are NULL when the workload
/// allows NULLs.
fn oracle_value(rng: &mut Lcg, nullable: bool) -> Option<i64> {
    if nullable && rng.range(4) == 0 {
        None
    } else {
        Some(rng.range(100) as i64)
    }
}

async fn collect_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|column| {
                        let array = batch.column(column);
                        if array.is_null(row) {
                            return "NULL".to_string();
                        }
                        // A plan change can reorder a floating-point
                        // aggregate by one ULP; compare floats at a fixed
                        // precision instead of their shortest representation.
                        match array.data_type() {
                            DataType::Float64 => format!(
                                "{:.12}",
                                array
                                    .as_any()
                                    .downcast_ref::<arrow_array::Float64Array>()
                                    .unwrap()
                                    .value(row)
                            ),
                            DataType::Float32 => format!(
                                "{:.6}",
                                array
                                    .as_any()
                                    .downcast_ref::<arrow_array::Float32Array>()
                                    .unwrap()
                                    .value(row)
                            ),
                            _ => array_value_to_string(array.as_ref(), row).unwrap(),
                        }
                    })
                    .collect(),
            );
        }
    }
    rows.sort();
    rows
}

async fn run_oracle(
    tag: &str,
    source_count: usize,
    mv_schema: SchemaRef,
    mv_primary_keys: Vec<String>,
    definition: &str,
    reference: &str,
    mv_query: &str,
) {
    run_oracle_with(
        tag,
        source_count,
        source_schema(),
        false,
        mv_schema,
        mv_primary_keys,
        definition,
        reference,
        mv_query,
    )
    .await;
}

/// Run one differential oracle over random mutation rounds.
///
/// `schema` seeds the source tables; when `nullable_values` is set some
/// inserted and updated rows carry a NULL value.
#[allow(clippy::too_many_arguments)]
async fn run_oracle_with(
    tag: &str,
    source_count: usize,
    schema: SchemaRef,
    nullable_values: bool,
    mv_schema: SchemaRef,
    mv_primary_keys: Vec<String>,
    definition: &str,
    reference: &str,
    mv_query: &str,
) {
    run_oracle_seeded(
        tag,
        source_count,
        schema,
        nullable_values,
        &[],
        mv_schema,
        mv_primary_keys,
        definition,
        reference,
        mv_query,
    )
    .await;
}

/// One initial row of a seeded oracle: `(source index, key, group, value)`.
type SeedRow = (usize, i64, &'static str, Option<i64>);

/// Run a differential oracle with initial rows in the sources, so joins on
/// keys or values that the random rounds would rarely produce still have
/// matches.
#[allow(clippy::too_many_arguments)]
async fn run_oracle_seeded(
    tag: &str,
    source_count: usize,
    schema: SchemaRef,
    nullable_values: bool,
    seed_rows: &[SeedRow],
    mv_schema: SchemaRef,
    mv_primary_keys: Vec<String>,
    definition: &str,
    reference: &str,
    mv_query: &str,
) {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let mv_name = format!("oracle_{tag}_mv_{suffix}");
    let ctx = SessionContext::new();
    let mut sources = Vec::with_capacity(source_count);
    let mut source_names = Vec::with_capacity(source_count);
    for index in 0..source_count {
        let source_name = format!("oracle_{tag}_src{index}_{suffix}");
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    source_name.clone(),
                    format!(
                        "file://{}",
                        dir.path().join(format!("src{index}")).display()
                    ),
                    schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column(CHANGE_COLUMN)
                .with_file_format(PhysicalFormat::Vortex),
            )
            .await
            .unwrap();
        ctx.register_table(
            source_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
        sources.push(source);
        source_names.push(source_name);
    }
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                mv_name.clone(),
                format!("file://{}", dir.path().join("mv").display()),
                mv_schema,
            )
            .with_primary_keys(mv_primary_keys)
            .with_file_format(PhysicalFormat::Vortex),
        )
        .await
        .unwrap();
    ctx.register_table(mv_name.as_str(), Arc::new(runtime.table_provider(&mv)))
        .unwrap();

    let substitute = |sql: &str| {
        let mut sql = sql.to_string();
        for (index, name) in source_names.iter().enumerate() {
            sql = sql.replace(&format!("__SRC{index}__"), name);
        }
        sql.replace("__SRC__", &source_names[0])
            .replace("__MV__", &mv_name)
    };
    // The executor's definition has no `op <> 'delete'` filter: `delete` rows
    // are retractions for the view.  The reference recompute must filter them
    // explicitly.
    let definition_sql = substitute(definition);
    let reference_sql = substitute(reference);
    let mv_sql = substitute(mv_query);
    let insert_sql = format!("INSERT INTO {mv_name} {definition_sql}");

    let executor = IvmSqlExecutor::new(runtime).with_session(ctx.clone());
    // The seed (and the round count) can be varied to hunt for bugs:
    // `IVM_ORACLE_SEED=7 IVM_ORACLE_ROUNDS=30 cargo test -p lakesoul-ivm \
    //  --test ivm_contracts sql_oracle::`. Every oracle mixes its tag into the seed so one run
    // covers distinct mutation streams.
    // A custom seed or round count may drive the random data into a sparse
    // state (the reference itself never produces a row); the run is then
    // vacuous rather than wrong, because every round still compares the view
    // with the reference.
    let custom_seed = std::env::var("IVM_ORACLE_SEED").is_ok()
        || std::env::var("IVM_ORACLE_ROUNDS").is_ok();
    let mut seed = std::env::var("IVM_ORACLE_SEED")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(42);
    for byte in tag.bytes() {
        seed = seed.wrapping_mul(31).wrapping_add(u64::from(byte));
    }
    let rounds = std::env::var("IVM_ORACLE_ROUNDS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(10);
    let mut rng = Lcg(seed);
    let mut live: Vec<Vec<(i64, String, Option<i64>)>> = vec![Vec::new(); source_count];
    let mut next_key = 0i64;
    let mut mv_rows = 0usize;
    for (source_index, key, group, value) in seed_rows {
        let rows = vec![(*key, (*group).to_string(), *value, "insert")];
        sources[*source_index]
            .append_batch(executor.runtime().client(), batch(&rows, &schema))
            .await
            .unwrap();
        live[*source_index].push((*key, (*group).to_string(), *value));
        next_key = next_key.max(*key + 1);
    }

    for round in 0..rounds {
        let mutations = 1 + rng.range(3) as usize;
        let mut rows_per_source: Vec<Vec<SourceRow>> = vec![Vec::new(); source_count];
        for _ in 0..mutations {
            let source_index = rng.range(source_count as u64) as usize;
            let live_rows = &mut live[source_index];
            let operation = rng.range(3);
            if operation == 0 || live_rows.is_empty() {
                // A new key.
                let key = next_key;
                next_key += 1;
                let group = format!("g{}", key % 3);
                let value = oracle_value(&mut rng, nullable_values);
                rows_per_source[source_index].push((key, group.clone(), value, "insert"));
                live_rows.push((key, group, value));
            } else {
                let index = rng.range(live_rows.len() as u64) as usize;
                let (key, group, _) = live_rows[index].clone();
                if operation == 1 {
                    // An update of the same key.
                    let value = oracle_value(&mut rng, nullable_values);
                    rows_per_source[source_index].push((
                        key,
                        group.clone(),
                        value,
                        "insert",
                    ));
                    live_rows[index] = (key, group, value);
                } else {
                    // A delete of the same key.
                    let value = live_rows[index].2;
                    rows_per_source[source_index].push((
                        key,
                        group.clone(),
                        value,
                        "delete",
                    ));
                    live_rows.swap_remove(index);
                }
            }
        }
        for (index, rows) in rows_per_source.iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            sources[index]
                .append_batch(executor.runtime().client(), batch(rows, &schema))
                .await
                .unwrap();
        }

        let execution = executor.execute(&insert_sql).await.unwrap();
        // Running the same statement again must be a no-op.
        executor.execute(&insert_sql).await.unwrap();

        let expected = collect_rows(&ctx, &reference_sql).await;
        let actual = collect_rows(&ctx, &mv_sql).await;
        mv_rows += actual.len();
        assert_eq!(
            actual, expected,
            "{tag}: round {round} after {} ({})",
            execution.action, execution.definition_hash
        );
    }
    assert!(
        mv_rows > 0 || custom_seed,
        "{tag}: the view stayed empty for every round"
    );
}

#[test_log::test(tokio::test)]
async fn oracle_join_key_expression_matches_full_recompute() {
    // A computed equality key (`a.v + 1 = b.v`) alongside a plain key; the
    // round mutations keep changing `v`, so the matches flip.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(10i64)),
        (0, 1, "g1", Some(20)),
        (1, 0, "g0", Some(11)),
        (1, 1, "g1", Some(21)),
    ];
    let key_exprs = JoinKeyExprs {
        left: vec![String::new(), "v + 1".to_string()],
        right: vec![String::new(), "v".to_string()],
    };
    let join_keys = vec!["k".to_string(), join_key_expression_name(0)];
    run_oracle_seeded(
        "joinkeyexpr",
        2,
        schema.clone(),
        false,
        &seed,
        keyed_join_view_schema_with_keys(
            &schema, &schema, &keys, &keys, &join_keys, &key_exprs, "v", "v",
        )
        .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.k, a.v, b.v FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         AND a.v + 1 = b.v",
        "SELECT a.k, a.v, b.v, a.k AS lpk, b.k AS rpk FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k WHERE a.op <> 'delete' \
         AND b.op <> 'delete' AND a.v + 1 = b.v",
        "SELECT k, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_lookup_join_key_expression_matches_full_recompute() {
    // A lookup LEFT join whose fact key is computed: `b.k = a.v + 1`.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let key_exprs = JoinKeyExprs {
        left: vec!["v + 1".to_string()],
        right: vec!["k".to_string()],
    };
    let join_keys = vec![join_key_expression_name(0)];
    run_oracle_seeded(
        "lookupkeyexpr",
        2,
        schema.clone(),
        false,
        &[
            (0usize, 1i64, "g0", Some(10i64)),
            (0, 2, "g1", Some(30)),
            (1, 11, "g0", Some(0)),
            (1, 31, "g1", Some(1)),
        ],
        lookup_join_view_schema_for(
            &schema, &schema, &keys, &keys, &join_keys, &key_exprs, "v", "v",
        )
        .unwrap(),
        keys.clone(),
        "SELECT a.k, a.v, b.v FROM __SRC__ a LEFT JOIN __SRC1__ b ON b.k = a.v + 1",
        "SELECT a.k, a.v, b.v FROM \
             (SELECT k, v FROM __SRC__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT * FROM __SRC1__ WHERE op <> 'delete') b ON b.k = a.v + 1",
        "SELECT k, left_value, right_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_left_join_key_expression_matches_full_recompute() {
    // The right side is not keyed by the computed key, so the shape is a pair
    // left join; two right rows matching one key keep their own pairs.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let key_exprs = JoinKeyExprs {
        left: vec!["v + 1".to_string()],
        right: vec!["v".to_string()],
    };
    let join_keys = vec![join_key_expression_name(0)];
    run_oracle_seeded(
        "leftkeyexpr",
        2,
        schema.clone(),
        false,
        &[
            (0usize, 1i64, "g0", Some(10i64)),
            (0, 2, "g1", Some(30)),
            (1, 7, "g0", Some(11)),
            (1, 8, "g0", Some(11)),
            (1, 9, "g1", Some(31)),
        ],
        left_join_view_schema_with_keys(
            &schema, &schema, &keys, &keys, &join_keys, &key_exprs, "v", "v",
        )
        .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.v, b.v AS bv FROM __SRC__ a LEFT JOIN __SRC1__ b ON a.v + 1 = b.v",
        "SELECT a.v, b.v, a.k, b.k FROM \
             (SELECT * FROM __SRC__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT * FROM __SRC1__ WHERE op <> 'delete') b ON a.v + 1 = b.v",
        "SELECT left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_join_null_safe_matches_full_recompute() {
    // A three-way inner chain compared with IS NOT DISTINCT FROM: NULL keys
    // match NULL keys at every step.
    let schema = nullable_source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", None),
        (0, 1, "g1", Some(10)),
        (1, 0, "g0", None),
        (1, 1, "g1", Some(10)),
        (2, 0, "g0", None),
        (2, 1, "g9", Some(10)),
    ];
    let columns = vec![
        MultiJoinColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        MultiJoinColumn {
            source: 0,
            column: "v".to_string(),
            name: "av".to_string(),
        },
        MultiJoinColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        MultiJoinColumn {
            source: 2,
            column: "g".to_string(),
            name: "cg".to_string(),
        },
    ];
    let primary_keys = vec![
        vec!["k".to_string()],
        vec!["k".to_string()],
        vec!["k".to_string()],
    ];
    run_oracle_seeded(
        "multijoinnullsafe",
        3,
        schema.clone(),
        true,
        &seed,
        multi_join_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &primary_keys,
            &columns,
        )
        .unwrap(),
        multi_join_primary_keys(&primary_keys),
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg FROM __SRC__ a \
         JOIN __SRC1__ b ON a.v IS NOT DISTINCT FROM b.v \
         JOIN __SRC2__ c ON b.v IS NOT DISTINCT FROM c.v",
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg, a.k AS p0, b.k AS p1, \
         c.k AS p2 FROM __SRC__ a \
         JOIN __SRC1__ b ON a.v IS NOT DISTINCT FROM b.v \
         JOIN __SRC2__ c ON b.v IS NOT DISTINCT FROM c.v \
         WHERE a.op <> 'delete' AND b.op <> 'delete' AND c.op <> 'delete'",
        "SELECT k, av, bv, cg, \"__pk0_k\", \"__pk1_k\", \"__pk2_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_join_key_expression_matches_full_recompute() {
    // A three-way inner join whose last key is computed on the middle source.
    let schema = source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(10i64)),
        (0, 1, "g1", Some(30)),
        (1, 0, "g0", Some(20)),
        (1, 1, "g1", Some(40)),
        (2, 0, "g0", Some(21)),
        (2, 5, "g2", Some(99)),
    ];
    let columns = vec![
        MultiJoinColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        MultiJoinColumn {
            source: 0,
            column: "v".to_string(),
            name: "av".to_string(),
        },
        MultiJoinColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        MultiJoinColumn {
            source: 2,
            column: "g".to_string(),
            name: "cg".to_string(),
        },
    ];
    let primary_keys = vec![
        vec!["k".to_string()],
        vec!["k".to_string()],
        vec!["k".to_string()],
    ];
    run_oracle_seeded(
        "multijointexpr",
        3,
        schema.clone(),
        false,
        &seed,
        multi_join_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &primary_keys,
            &columns,
        )
        .unwrap(),
        multi_join_primary_keys(&primary_keys),
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k JOIN __SRC2__ c ON b.v + 1 = c.v",
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg, a.k AS p0, b.k AS p1, \
         c.k AS p2 FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         JOIN __SRC2__ c ON b.v + 1 = c.v \
         WHERE a.op <> 'delete' AND b.op <> 'delete' AND c.op <> 'delete'",
        "SELECT k, av, bv, cg, \"__pk0_k\", \"__pk1_k\", \"__pk2_k\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_lookup_chain_key_expression_matches_full_recompute() {
    // A chain whose last step key is computed on the step source; the
    // computed key is not the step's primary key, so it is a 1:N step.
    let schema = source_schema();
    let steps = vec![
        LookupChainStep {
            source: 1,
            left: true,
            keys: vec!["k".to_string()],
            right_keys: vec!["k".to_string()],
            key_sources: Vec::new(),
            unique: true,
            key_exprs: JoinKeyExprs::default(),
        },
        LookupChainStep {
            source: 2,
            left: true,
            keys: vec!["v".to_string()],
            right_keys: vec![join_key_expression_name(0)],
            key_sources: vec![1],
            unique: false,
            key_exprs: JoinKeyExprs {
                left: vec![String::new()],
                right: vec!["v + 1".to_string()],
            },
        },
    ];
    let columns = vec![
        LookupChainColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        LookupChainColumn {
            source: 0,
            column: "v".to_string(),
            name: "v".to_string(),
        },
        LookupChainColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        LookupChainColumn {
            source: 2,
            column: "v".to_string(),
            name: "cv".to_string(),
        },
        LookupChainColumn {
            source: 2,
            column: "k".to_string(),
            name: "ck".to_string(),
        },
    ];
    run_oracle_seeded(
        "chainkeyexpr",
        3,
        schema.clone(),
        false,
        &[
            (0usize, 1i64, "g0", Some(10i64)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(20)),
            (1, 3, "g0", Some(50)),
            (2, 7, "g0", Some(19)),
            (2, 8, "g0", Some(19)),
            (2, 9, "g1", Some(49)),
        ],
        lookup_chain_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &steps,
            &columns,
        )
        .unwrap(),
        vec!["k".to_string(), lookup_chain_step_id_column(2)],
        "SELECT a.k, a.v, b.v AS bv, c.v AS cv, c.k AS ck FROM __SRC0__ a \
         LEFT JOIN __SRC1__ b ON b.k = a.k \
         LEFT JOIN __SRC2__ c ON b.v = c.v + 1",
        "SELECT a.k, a.v, b.v, c.v, c.k FROM \
             (SELECT k, v FROM __SRC0__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT k, v FROM __SRC1__ WHERE op <> 'delete') b ON b.k = a.k \
         LEFT JOIN (SELECT k, v FROM __SRC2__ WHERE op <> 'delete') c ON b.v = c.v + 1",
        "SELECT k, v, bv, cv, ck FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_having_expression_aggregate_matches_full_recompute() {
    // HAVING reads an aggregate form the select list does not carry: the
    // multi-aggregate layout materializes both forms.
    let schema = source_schema();
    run_oracle_seeded(
        "havingexpr",
        1,
        schema.clone(),
        false,
        &[
            (0usize, 1i64, "g0", Some(10i64)),
            (0, 2, "g0", Some(30)),
            (0, 3, "g1", Some(5)),
        ],
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("sum_value".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, sum(v) FROM __SRC__ GROUP BY g HAVING sum(v * 2) > 30",
        "SELECT g, sum(v) FROM (SELECT * FROM __SRC__ WHERE op <> 'delete') \
         GROUP BY g HAVING sum(v * 2) > 30",
        "SELECT g, sum_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_left_aggregate_count_matches_full_recompute() {
    // The select-list COUNT family: a key without rows counts zero.
    let schema = source_schema();
    run_oracle_seeded(
        "leftcount",
        2,
        schema.clone(),
        false,
        &[
            (0usize, 1i64, "g0", Some(10i64)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 1, "g0", Some(6)),
        ],
        left_aggregate_mv_schema_for(
            &schema,
            &["k".to_string(), "g".to_string(), "v".to_string()],
            "c",
            &DataType::Int64,
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, s.g, s.v, \
         (SELECT count(u.v) FROM __SRC1__ u WHERE u.k = s.k) AS c FROM __SRC__ s",
        "SELECT s.k, s.g, s.v, (SELECT count(u.v) FROM \
             (SELECT * FROM __SRC1__ WHERE op <> 'delete') u WHERE u.k = s.k) AS c \
         FROM (SELECT * FROM __SRC__ WHERE op <> 'delete') s",
        "SELECT k, g, v, c FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_null_safe_inner_join_matches_full_recompute() {
    // `IS NOT DISTINCT FROM` keys: NULL matches NULL, and the round mutations
    // keep moving values between NULL and non-NULL on both sides.
    let schema = nullable_source_schema();
    let keys = vec!["k".to_string()];
    let join_keys = vec!["v".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", None),
        (0, 1, "g1", Some(10)),
        (0, 2, "g2", None),
        (1, 0, "g0", None),
        (1, 1, "g1", Some(20)),
        (1, 2, "g2", Some(10)),
    ];
    run_oracle_seeded(
        "nullsafejoin",
        2,
        schema.clone(),
        true,
        &seed,
        nullable_join_key_schema(
            &keyed_join_view_schema_for(
                &schema, &schema, &keys, &keys, &join_keys, "k", "k",
            )
            .unwrap(),
            join_keys.len(),
        ),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.v, a.k, b.k FROM __SRC__ a JOIN __SRC1__ b \
         ON a.v IS NOT DISTINCT FROM b.v",
        "SELECT a.v, a.k, b.k, a.k AS lpk, b.k AS rpk FROM __SRC__ a \
         JOIN __SRC1__ b ON a.v IS NOT DISTINCT FROM b.v \
         WHERE a.op <> 'delete' AND b.op <> 'delete'",
        "SELECT v, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_null_safe_left_join_matches_full_recompute() {
    // A null-safe LEFT join: NULL keys match, unmatched left rows stay padded.
    let schema = nullable_source_schema();
    let keys = vec!["k".to_string()];
    let join_keys = vec!["v".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", None),
        (0, 1, "g1", Some(10)),
        (0, 2, "g2", None),
        (1, 0, "g0", None),
        (1, 1, "g1", Some(20)),
        (1, 2, "g2", Some(10)),
    ];
    run_oracle_seeded(
        "nullsafeleft",
        2,
        schema.clone(),
        true,
        &seed,
        nullable_join_key_schema(
            &left_join_view_schema_for(
                &schema, &schema, &keys, &keys, &join_keys, "k", "k",
            )
            .unwrap(),
            join_keys.len(),
        ),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.v, a.k, b.k FROM __SRC__ a LEFT JOIN __SRC1__ b \
         ON a.v IS NOT DISTINCT FROM b.v",
        "SELECT a.v, a.k, b.k, a.k AS lpk, b.k AS rpk FROM \
         (SELECT * FROM __SRC__ WHERE op <> 'delete') a LEFT JOIN \
         (SELECT * FROM __SRC1__ WHERE op <> 'delete') b \
         ON a.v IS NOT DISTINCT FROM b.v",
        "SELECT v, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_null_safe_full_join_matches_full_recompute() {
    // A null-safe FULL join: both sides may be padded, so the common key
    // column and the original left key are materialized separately.
    let schema = nullable_source_schema();
    let keys = vec!["k".to_string()];
    let join_keys = vec!["v".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", None),
        (0, 1, "g1", Some(10)),
        (0, 2, "g2", None),
        (1, 0, "g0", None),
        (1, 1, "g1", Some(20)),
        (1, 2, "g2", Some(10)),
    ];
    run_oracle_seeded(
        "nullsafefull",
        2,
        schema.clone(),
        true,
        &seed,
        nullable_join_key_schema(
            &wide_outer_join_view_schema_for(
                &schema,
                &schema,
                &keys,
                &keys,
                &join_keys,
                &[
                    JoinOutputColumn {
                        side: JoinSide::Left,
                        column: "v".to_string(),
                        name: "__ivm_left_key_v".to_string(),
                    },
                    JoinOutputColumn {
                        side: JoinSide::Left,
                        column: "k".to_string(),
                        name: "lk".to_string(),
                    },
                    JoinOutputColumn {
                        side: JoinSide::Right,
                        column: "k".to_string(),
                        name: "rk".to_string(),
                    },
                ],
            )
            .unwrap(),
            join_keys.len(),
        ),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.v, a.k AS lk, b.k AS rk FROM __SRC__ a FULL JOIN __SRC1__ b \
         ON a.v IS NOT DISTINCT FROM b.v",
        "SELECT coalesce(a.v, b.v) AS v, a.v AS lv, a.k AS lk, b.k AS rk, \
                a.k AS lpk, b.k AS rpk \
         FROM (SELECT * FROM __SRC__ WHERE op <> 'delete') a FULL JOIN \
         (SELECT * FROM __SRC1__ WHERE op <> 'delete') b \
         ON a.v IS NOT DISTINCT FROM b.v",
        "SELECT v, \"__ivm_left_key_v\", lk, rk, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_window_clauses_matches_full_recompute() {
    // Two window clauses with different partition/order in one statement.
    let groups = vec![
        WindowGroupSpec {
            partition_keys: vec!["v".to_string()],
            order_keys: Vec::new(),
            order_by: Vec::new(),
            columns: vec![WindowColumn {
                function: WindowFunction::Sum,
                value_column: Some("v".to_string()),
                window_args: None,
                window_filter: None,
                ignore_nulls: false,
                window_frame: None,
                column: "cnt".to_string(),
            }],
        },
        WindowGroupSpec {
            partition_keys: vec!["g".to_string()],
            order_keys: vec!["v".to_string()],
            order_by: Vec::new(),
            columns: vec![WindowColumn {
                function: WindowFunction::RowNumber,
                value_column: None,
                window_args: None,
                window_filter: None,
                ignore_nulls: false,
                window_frame: None,
                column: "rn".to_string(),
            }],
        },
    ];
    run_oracle(
        "multiwindowclauses",
        1,
        multi_window_mv_schema_for(&source_schema(), &["k".to_string()], &groups)
            .unwrap(),
        vec!["k".to_string()],
        "SELECT k, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn, \
                SUM(v) OVER (PARTITION BY v) AS cnt FROM __SRC__",
        "SELECT k, v, g, SUM(v) OVER (PARTITION BY v) AS cnt, \
                ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn \
         FROM __SRC__ WHERE op <> 'delete'",
        "SELECT k, v, g, cnt, rn FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_min_max_group_expr_matches_full_recompute() {
    // MIN over a computed group key.
    run_oracle(
        "minmaxgroupexpr",
        1,
        min_max_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            Some("v"),
            None,
            MinMaxKind::Min,
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, MIN(v) FROM __SRC__ WHERE v > 30 GROUP BY bucket",
        "SELECT v % 10 AS bucket, MIN(v) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY bucket",
        "SELECT bucket, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_distinct_group_expr_matches_full_recompute() {
    // COUNT(DISTINCT) over a computed group key.
    run_oracle(
        "distinctgroupexpr",
        1,
        distinct_agg_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            "g",
            DistinctAggKind::Count,
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, COUNT(DISTINCT g) FROM __SRC__ \
         WHERE v > 30 GROUP BY bucket",
        "SELECT v % 10 AS bucket, COUNT(DISTINCT g) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY bucket",
        "SELECT bucket, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_semi_join_matches_full_recompute() {
    // `WHERE EXISTS` decorrelates into a LeftSemi join.
    run_oracle(
        "semijoin",
        2,
        semi_anti_mv_schema_for(&source_schema(), &["k".to_string(), "g".to_string()])
            .unwrap(),
        vec!["k".to_string()],
        "SELECT k, g FROM __SRC__ f \
         WHERE EXISTS (SELECT 1 FROM __SRC1__ d WHERE d.g = f.g)",
        "SELECT k, g FROM __SRC__ f \
         WHERE EXISTS (SELECT 1 FROM __SRC1__ d WHERE d.g = f.g)",
        "SELECT k, g FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_anti_join_matches_full_recompute() {
    // `WHERE NOT EXISTS` decorrelates into a LeftAnti join.
    run_oracle(
        "antijoin",
        2,
        semi_anti_mv_schema_for(&source_schema(), &["k".to_string(), "g".to_string()])
            .unwrap(),
        vec!["k".to_string()],
        "SELECT k, g FROM __SRC__ f \
         WHERE NOT EXISTS (SELECT 1 FROM __SRC1__ d WHERE d.k = f.k)",
        "SELECT k, g FROM __SRC__ f \
         WHERE NOT EXISTS (SELECT 1 FROM __SRC1__ d WHERE d.k = f.k)",
        "SELECT k, g FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_cte_matches_full_recompute() {
    // A CTE is inlined by the planner; the view sees the filtered source.
    run_oracle(
        "cte",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "WITH filtered AS (SELECT g, v FROM __SRC__ WHERE v > 30) \
         SELECT g, SUM(v) FROM filtered GROUP BY g",
        "SELECT g, SUM(v) AS sum_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, sum_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_group_expr_matches_full_recompute() {
    // The group key is a rendered expression instead of a plain column.
    run_oracle(
        "groupexpr",
        1,
        sum_count_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            Some("v"),
            None,
            false,
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM __SRC__ WHERE v > 30 GROUP BY bucket",
        "SELECT v % 10 AS bucket, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30 GROUP BY bucket",
        "SELECT bucket, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_sum_expr_matches_full_recompute() {
    // The value is a rendered expression instead of a plain column.
    run_oracle(
        "sumexpr",
        1,
        sum_expr_mv_schema_for(&source_schema(), &["g".to_string()], "v * 2", false)
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v * 2) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE v > 30 GROUP BY g",
        "SELECT g, SUM(v * 2) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_sum_count_matches_full_recompute() {
    run_oracle(
        "sum",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ GROUP BY g",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_aggregate_filter_matches_full_recompute() {
    // The aggregate FILTER is materialized while the row count stays
    // unfiltered, so groups without a matching row keep their NULL sum.
    run_oracle(
        "aggfilter",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) FILTER (WHERE v > 30) AS sum_v, COUNT(*) AS count_v \
         FROM __SRC__ GROUP BY g",
        "SELECT g, SUM(v) FILTER (WHERE v > 30) AS sum_v, COUNT(*) AS count_v \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_count_filter_matches_full_recompute() {
    // COUNT(column) FILTER counts the non-NULL values that match.
    let schema = nullable_source_schema();
    run_oracle_with(
        "countfilter",
        1,
        schema.clone(),
        true,
        sum_count_mv_schema_for(&schema, &["g".to_string()], None).unwrap(),
        vec!["g".to_string()],
        "SELECT g, COUNT(v) FILTER (WHERE v > 30) AS count_v FROM __SRC__ \
         GROUP BY g",
        "SELECT g, COUNT(v) FILTER (WHERE v > 30) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, \"__ivm_nonnull_count\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_array_agg_matches_full_recompute() {
    run_oracle(
        "arrayagg",
        1,
        array_agg_mv_schema_for(&source_schema(), &["g".to_string()], "v").unwrap(),
        vec!["g".to_string()],
        "SELECT g, ARRAY_AGG(v ORDER BY k) FROM __SRC__ GROUP BY g",
        "SELECT g, ARRAY_AGG(v ORDER BY k) AS array_agg_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, array_agg_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_array_agg_expr_matches_full_recompute() {
    run_oracle(
        "arrayaggexpr",
        1,
        array_agg_expr_mv_schema_for(&source_schema(), &["g".to_string()], "v * 2")
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, ARRAY_AGG(v * 2 ORDER BY k) FROM __SRC__ GROUP BY g",
        "SELECT g, ARRAY_AGG(v * 2 ORDER BY k) AS array_agg_value FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, array_agg_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_string_agg_expr_matches_full_recompute() {
    // The concatenated value is an expression (a cast), not a plain column.
    run_oracle(
        "stringaggexpr",
        1,
        string_agg_expr_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "CAST(v AS VARCHAR)",
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY k) FROM __SRC__ \
         GROUP BY g",
        "SELECT g, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY k) AS string_agg_value \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY g",
        "SELECT g, string_agg_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_string_agg_matches_full_recompute() {
    // The aggregate ordering makes the concatenation deterministic, so the
    // incremental result must match the full recompute exactly.
    run_oracle(
        "stringagg",
        1,
        string_agg_mv_schema_for(&source_schema(), &["g".to_string()], "g").unwrap(),
        vec!["g".to_string()],
        "SELECT g, STRING_AGG(g, '|' ORDER BY k) FROM __SRC__ GROUP BY g",
        "SELECT g, STRING_AGG(g, '|' ORDER BY k) AS string_agg_g FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, string_agg_g FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_count_column_matches_full_recompute() {
    // COUNT(column) counts non-NULL values through the shared non-NULL count.
    let schema = nullable_source_schema();
    run_oracle_with(
        "countcolumn",
        1,
        schema.clone(),
        true,
        sum_count_mv_schema_for(&schema, &["g".to_string()], None).unwrap(),
        vec!["g".to_string()],
        "SELECT g, COUNT(v) AS count_v FROM __SRC__ GROUP BY g",
        "SELECT g, COUNT(v) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, \"__ivm_nonnull_count\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_min_expr_matches_full_recompute() {
    run_oracle(
        "minexpr",
        1,
        min_max_expr_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "v * 2",
            MinMaxKind::Min,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, MIN(v * 2) AS value FROM __SRC__ \
         WHERE v > 30 GROUP BY g",
        "SELECT g, MIN(v * 2) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_min_matches_full_recompute() {
    run_oracle(
        "min",
        1,
        min_max_mv_schema_for(&source_schema(), &["g".to_string()], "v", MinMaxKind::Min)
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, MIN(v) AS value FROM __SRC__ GROUP BY g",
        "SELECT g, MIN(v) AS value FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_sum_count_where_matches_full_recompute() {
    // Updates crossing the threshold in both directions are the interesting
    // cases: the old value must be retracted only when it matched.
    run_oracle(
        "sumwhere",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE v > 30 GROUP BY g",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_min_where_matches_full_recompute() {
    run_oracle(
        "minwhere",
        1,
        min_max_mv_schema_for(&source_schema(), &["g".to_string()], "v", MinMaxKind::Min)
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, MIN(v) AS value FROM __SRC__ \
         WHERE v > 30 AND g <> 'g1' GROUP BY g",
        "SELECT g, MIN(v) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 AND g <> 'g1' GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}
#[test_log::test(tokio::test)]
async fn oracle_window_where_matches_full_recompute() {
    run_oracle(
        "windowwhere",
        1,
        window_ranking_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::RowNumber,
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT k, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) \
         FROM __SRC__ WHERE v > 30",
        "SELECT g, k, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) AS \"row_number\" \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, \"row_number\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_window_order_expr_matches_full_recompute() {
    // The ordering key is a rendered expression; the runtime appends the
    // primary keys to the ordering to break ties.
    run_oracle(
        "windoworderexpr",
        1,
        window_ranking_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::RowNumber,
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT k, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v % 10) \
         FROM __SRC__",
        "SELECT g, k, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v % 10, k) \
             AS \"row_number\" \
         FROM __SRC__ WHERE op <> 'delete'",
        "SELECT g, k, \"row_number\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_string_agg_order_expr_matches_full_recompute() {
    // The aggregate ordering mixes a rendered expression with a plain column,
    // which keeps the concatenation deterministic.
    run_oracle(
        "stringaggorderexpr",
        1,
        string_agg_expr_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "CAST(v AS VARCHAR)",
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY v % 10, k) \
         FROM __SRC__ WHERE v > 30 GROUP BY g",
        "SELECT g, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY v % 10, k) \
             AS string_agg_value \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, string_agg_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_desc_window_matches_full_recompute() {
    // The runtime appends the primary keys to the descending ordering, so the
    // reference uses `v DESC, k`.
    run_oracle(
        "descwindow",
        1,
        window_ranking_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::RowNumber,
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT k, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC) \
         FROM __SRC__",
        "SELECT g, k, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, k) \
             AS \"row_number\" \
         FROM __SRC__ WHERE op <> 'delete'",
        "SELECT g, k, \"row_number\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_top_k_desc_matches_full_recompute() {
    run_oracle(
        "topkdesc",
        1,
        top_k_mv_schema_for(
            &source_schema(),
            &["k".to_string()],
            &["k".to_string(), "g".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT k, g, v FROM (SELECT k, g, v, \
             ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC) AS rn \
             FROM __SRC__) t WHERE rn <= 2",
        "SELECT k, g, v FROM (SELECT k, g, v, \
             ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, k) AS rn \
             FROM __SRC__ WHERE op <> 'delete') t WHERE rn <= 2",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_top_k_where_matches_full_recompute() {
    run_oracle(
        "topkwhere",
        1,
        top_k_mv_schema_for(
            &source_schema(),
            &["k".to_string()],
            &["k".to_string(), "g".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT k, g, v FROM (SELECT k, g, v, \
             ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) AS rn \
             FROM __SRC__ WHERE v > 30) t WHERE rn <= 2",
        "SELECT k, g, v FROM (SELECT k, g, v, \
             ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) AS rn \
             FROM __SRC__ WHERE op <> 'delete' AND v > 30) t WHERE rn <= 2",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_order_by_limit_matches_full_recompute() {
    // `ORDER BY ... LIMIT k`: a global top-k.  The raw statement's boundary
    // ties are arbitrary, so the reference ranks with the source primary key
    // as the final tie-break, exactly like the maintained view.
    let schema = nullable_source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", None),
        (0, 1, "g1", Some(10)),
        (0, 2, "g2", Some(20)),
        (0, 3, "g0", Some(5)),
        (0, 4, "g1", Some(15)),
    ];
    run_oracle_seeded(
        "orderbylimit",
        1,
        schema.clone(),
        true,
        &seed,
        top_k_mv_schema_for(
            &schema,
            &["k".to_string()],
            &["k".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT k, v FROM __SRC__ ORDER BY v DESC LIMIT 3",
        "SELECT k, v FROM (SELECT k, v, \
             ROW_NUMBER() OVER (ORDER BY v DESC NULLS FIRST, k) AS rn \
             FROM __SRC__ WHERE op <> 'delete') t WHERE rn <= 3",
        "SELECT k, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_window_matches_full_recompute() {
    // Several window functions sharing one window specification.
    let columns = vec![
        WindowColumn::new(WindowFunction::Sum)
            .with_value("v")
            .with_column("total"),
        WindowColumn::new(WindowFunction::Count).with_column("n"),
    ];
    run_oracle(
        "multiwindow",
        1,
        window_columns_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            &columns,
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT g, k, SUM(v) OVER w AS total, COUNT(*) OVER w AS n \
         FROM __SRC__ WHERE v > 30 WINDOW w AS (PARTITION BY g)",
        "SELECT g, k, SUM(v) OVER (PARTITION BY g) AS total, \
                COUNT(*) OVER (PARTITION BY g) AS n \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, total, n FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_row_number_matches_full_recompute() {
    // A global window without PARTITION BY; the runtime appends the primary
    // keys to the ordering.
    run_oracle(
        "globalrownumber",
        1,
        window_ranking_mv_schema_for(
            &source_schema(),
            &[],
            &["k".to_string()],
            WindowFunction::RowNumber,
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT k, ROW_NUMBER() OVER (ORDER BY v, k) AS row_number \
         FROM __SRC__ WHERE v > 30",
        "SELECT k, ROW_NUMBER() OVER (ORDER BY v, k) AS row_number \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT k, row_number FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_window_filter_matches_full_recompute() {
    // FILTER membership changes as values move across the threshold.
    run_oracle(
        "windowfilter",
        1,
        window_aggregate_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::Sum,
            Some("v"),
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT g, k, SUM(v) FILTER (WHERE v > 50) OVER (PARTITION BY g ORDER BY v, k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS sum_v \
         FROM __SRC__ WHERE v > 30",
        "SELECT g, k, SUM(v) FILTER (WHERE v > 50) OVER (PARTITION BY g ORDER BY v, k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS sum_v \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, sum_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_ntile_matches_full_recompute() {
    // The runtime appends the primary keys to the ordering, so the reference
    // uses the same refined ordering.
    run_oracle(
        "ntile",
        1,
        window_ranking_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::Ntile,
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT g, k, NTILE(3) OVER (PARTITION BY g ORDER BY v, k) AS ntile \
         FROM __SRC__ WHERE v > 30",
        "SELECT g, k, NTILE(3) OVER (PARTITION BY g ORDER BY v, k) AS ntile \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, ntile FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_first_value_matches_full_recompute() {
    // A whole-partition frame; the ordering includes the source key, so the
    // first value is deterministic.
    run_oracle(
        "firstvalue",
        1,
        window_value_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::FirstValue,
            "v",
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT g, k, FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY v, k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_value_v \
         FROM __SRC__ WHERE v > 30",
        "SELECT g, k, FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY v, k \
         ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_value_v \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, first_value_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_lag_matches_full_recompute() {
    // The runtime appends the primary keys to the ordering, so the reference
    // uses the same refined ordering.
    run_oracle(
        "lag",
        1,
        window_value_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &["k".to_string()],
            WindowFunction::Lag,
            "v",
        )
        .unwrap(),
        vec!["g".to_string(), "k".to_string()],
        "SELECT g, k, LAG(v, 1, 0) OVER (PARTITION BY g ORDER BY v, k) AS lag_v \
         FROM __SRC__ WHERE v > 30",
        "SELECT g, k, LAG(v, 1, 0) OVER (PARTITION BY g ORDER BY v, k) AS lag_v \
         FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT g, k, lag_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_select_distinct_matches_full_recompute() {
    // DISTINCT over the value column: values enter and leave the view as
    // updates and deletes change the multiset.
    run_oracle(
        "selectdistinct",
        1,
        sum_count_mv_schema_for(&source_schema(), &["v".to_string()], None).unwrap(),
        vec!["v".to_string()],
        "SELECT DISTINCT v FROM __SRC__ WHERE v > 30",
        "SELECT DISTINCT v FROM __SRC__ WHERE op <> 'delete' AND v > 30",
        "SELECT v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_count_distinct_matches_full_recompute() {
    // The optimizer splits COUNT(DISTINCT v); the SQL entry must reconstruct
    // the distinct view from the two-level aggregate plan.
    run_oracle(
        "countdistinct",
        1,
        distinct_agg_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "v",
            DistinctAggKind::Count,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, COUNT(DISTINCT v) AS value FROM __SRC__ \
         WHERE v > 30 GROUP BY g",
        "SELECT g, COUNT(DISTINCT v) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_sum_distinct_matches_full_recompute() {
    run_oracle(
        "sumdistinct",
        1,
        distinct_agg_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "v",
            DistinctAggKind::Sum,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(DISTINCT v) AS value FROM __SRC__ \
         WHERE v > 30 GROUP BY g",
        "SELECT g, SUM(DISTINCT v) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_array_agg_group_expr_matches_full_recompute() {
    // A computed group key together with a computed element.
    run_oracle(
        "arrayagg_groupexpr",
        1,
        array_agg_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            None,
            Some("v * 2"),
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, ARRAY_AGG(v * 2 ORDER BY k) FROM __SRC__ \
         GROUP BY bucket",
        "SELECT v % 10 AS bucket, ARRAY_AGG(v * 2 ORDER BY k) AS array_agg_value \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY bucket",
        "SELECT bucket, array_agg_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_string_agg_group_expr_matches_full_recompute() {
    // A computed group key together with a computed value.
    run_oracle(
        "stringagg_groupexpr",
        1,
        string_agg_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            None,
            Some("CAST(v AS VARCHAR)"),
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY k) \
         FROM __SRC__ GROUP BY bucket",
        "SELECT v % 10 AS bucket, STRING_AGG(CAST(v AS VARCHAR), '|' ORDER BY k) \
         AS string_agg_value FROM __SRC__ WHERE op <> 'delete' GROUP BY bucket",
        "SELECT bucket, string_agg_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_median_group_expr_matches_full_recompute() {
    // The median family recomputes the affected computed groups.
    run_oracle(
        "median_groupexpr",
        1,
        median_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            Some("v"),
            None,
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, MEDIAN(v) AS median_v FROM __SRC__ \
         WHERE v > 30 GROUP BY bucket",
        "SELECT v % 10 AS bucket, MEDIAN(v) AS median_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY bucket",
        "SELECT bucket, median_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_variance_expr_matches_full_recompute() {
    // The variance argument may be a rendered expression.
    run_oracle(
        "varianceexpr",
        1,
        variance_groups_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            None,
            Some("v * 2"),
            VarianceKind::VarSamp,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, VAR_SAMP(v * 2) AS variance_v FROM __SRC__ WHERE v > 30 \
         GROUP BY g",
        "SELECT g, VAR_SAMP(v * 2) AS variance_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, variance_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_median_expr_matches_full_recompute() {
    // The median argument may be a rendered expression.
    run_oracle(
        "medianexpr",
        1,
        median_groups_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            None,
            Some("v * 2"),
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, MEDIAN(v * 2) AS median_v FROM __SRC__ WHERE v > 30 GROUP BY g",
        "SELECT g, MEDIAN(v * 2) AS median_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, median_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_median_matches_full_recompute() {
    // The median is order-independent, so the pruned incremental recompute is
    // bit-identical to the full one.
    run_oracle(
        "median",
        1,
        median_mv_schema_for(&source_schema(), &["g".to_string()], "v").unwrap(),
        vec!["g".to_string()],
        "SELECT g, MEDIAN(v) AS median_v FROM __SRC__ WHERE v > 30 GROUP BY g",
        "SELECT g, MEDIAN(v) AS median_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, median_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_variance_matches_full_recompute() {
    run_oracle(
        "variance",
        1,
        variance_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            "v",
            VarianceKind::VarSamp,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, VAR_SAMP(v) AS variance_v FROM __SRC__ WHERE v > 30 GROUP BY g",
        "SELECT g, VAR_SAMP(v) AS variance_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, variance_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_variance_group_expr_matches_full_recompute() {
    // The variance family recomputes the affected computed groups.
    run_oracle(
        "variance_groupexpr",
        1,
        variance_groups_mv_schema_for(
            &source_schema(),
            &["bucket".to_string()],
            &["v % 10".to_string()],
            Some("v"),
            None,
            VarianceKind::VarSamp,
        )
        .unwrap(),
        vec!["bucket".to_string()],
        "SELECT v % 10 AS bucket, VAR_SAMP(v) AS variance_v FROM __SRC__ \
         WHERE v > 30 GROUP BY bucket",
        "SELECT v % 10 AS bucket, VAR_SAMP(v) AS variance_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY bucket",
        "SELECT bucket, variance_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_union_distinct_projection_matches_full_recompute() {
    // The distinct key is a projected subset (renamed), so updates to the
    // other columns must not change the occurrence counts.
    run_oracle(
        "uniondistinctproj",
        2,
        union_distinct_mv_schema_for(
            &union_output_schema_for(
                &source_schema(),
                &["id".to_string(), "name".to_string()],
                &["k".to_string(), "g".to_string()],
            )
            .unwrap(),
        ),
        vec!["id".to_string(), "name".to_string()],
        "SELECT k AS id, g AS name FROM __SRC__ UNION SELECT k AS id, g AS name FROM __SRC1__",
        "SELECT k AS id, g AS name, count(*) AS count_v FROM (SELECT k, g FROM __SRC__ \
         WHERE op <> 'delete' UNION ALL SELECT k, g FROM __SRC1__ \
         WHERE op <> 'delete') t GROUP BY k, g",
        "SELECT id, name, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_union_distinct_matches_full_recompute() {
    // Two keyed sources unioned with deduplication: the MV keeps the
    // occurrence counts, so the reference counts the unioned logical rows.
    run_oracle(
        "uniondistinct",
        2,
        union_distinct_mv_schema_for(
            &union_output_schema_for(
                &source_schema(),
                &["k".to_string(), "g".to_string(), "v".to_string()],
                &[],
            )
            .unwrap(),
        ),
        vec!["k".to_string(), "g".to_string(), "v".to_string()],
        "SELECT k, g, v FROM __SRC__ UNION SELECT k, g, v FROM __SRC1__",
        "SELECT k, g, v, count(*) AS count_v FROM (SELECT k, g, v FROM __SRC__ \
         WHERE op <> 'delete' UNION ALL SELECT k, g, v FROM __SRC1__ \
         WHERE op <> 'delete') t GROUP BY k, g, v",
        "SELECT k, g, v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_avg_matches_full_recompute() {
    // AVG is derived from the maintained sum and non-NULL count; integer sums
    // keep the incremental division bit-identical to the full recompute.
    run_oracle(
        "avg",
        1,
        avg_mv_schema_for(&source_schema(), &["g".to_string()], "v").unwrap(),
        vec!["g".to_string()],
        "SELECT g, AVG(v) AS avg_v FROM __SRC__ WHERE v > 30 GROUP BY g",
        "SELECT g, AVG(v) AS avg_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g",
        "SELECT g, avg_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_sum_count_having_matches_full_recompute() {
    // HAVING keeps qualifying groups only; the incremental path recomputes
    // groups that were previously kept out of the MV.
    run_oracle(
        "having",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE v > 30 GROUP BY g HAVING COUNT(*) >= 2 OR g = 'g2'",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g \
         HAVING COUNT(*) >= 2 OR g = 'g2'",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_min_having_matches_full_recompute() {
    run_oracle(
        "minhaving",
        1,
        min_max_mv_schema_for(&source_schema(), &["g".to_string()], "v", MinMaxKind::Min)
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, MIN(v) AS value FROM __SRC__ WHERE v > 30 GROUP BY g \
         HAVING MIN(v) <= 40 OR g = 'g2'",
        "SELECT g, MIN(v) AS value FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g \
         HAVING MIN(v) <= 40 OR g = 'g2'",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_union_all_where_matches_full_recompute() {
    run_oracle(
        "unionwhere",
        2,
        union_all_mv_schema_for(&source_schema()).unwrap(),
        vec![IVM_SOURCE_COLUMN.to_string(), "k".to_string()],
        "SELECT * FROM __SRC0__ WHERE v > 30 \
         UNION ALL SELECT * FROM __SRC1__ WHERE g <> 'g2'",
        "SELECT k, g, v, 0 AS __ivm_source FROM __SRC0__ \
         WHERE op <> 'delete' AND v > 30 \
         UNION ALL SELECT k, g, v, 1 AS __ivm_source FROM __SRC1__ \
         WHERE op <> 'delete' AND g <> 'g2'",
        "SELECT k, g, v, __ivm_source FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_inner_join_names_matches_full_recompute() {
    // A differently named inner join key (`a.k = b.v`); the MV keeps the left
    // key name and both key columns stay out of the payloads.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(0i64)),
        (0, 1, "g1", Some(1)),
        (1, 2, "g0", Some(0)),
        (1, 3, "g1", Some(1)),
    ];
    run_oracle_seeded(
        "joininnames",
        2,
        schema.clone(),
        false,
        &seed,
        keyed_join_view_schema_for(&schema, &schema, &keys, &keys, &keys, "g", "g")
            .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.k, a.g, b.g FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.v",
        "SELECT a.k, a.g, b.g, a.k AS lpk, b.k AS rpk FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.v \
         WHERE a.op <> 'delete' AND b.op <> 'delete'",
        "SELECT k, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_theta_join_matches_full_recompute() {
    // An inner join with a non-equality pair condition and a side filter.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(50i64)),
        (0, 1, "g1", Some(10)),
        (1, 0, "g0", Some(20)),
        (1, 1, "g1", Some(60)),
    ];
    run_oracle_seeded(
        "thetajoin",
        2,
        schema.clone(),
        false,
        &seed,
        keyed_join_view_schema_for(&schema, &schema, &keys, &keys, &keys, "v", "v")
            .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.k, a.v, b.v FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         WHERE a.v > 20 AND a.v > b.v",
        "SELECT a.k, a.v, b.v, a.k AS lpk, b.k AS rpk FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k WHERE a.op <> 'delete' \
         AND b.op <> 'delete' AND a.v > 20 AND a.v > b.v",
        "SELECT k, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_theta_join_hidden_columns_matches_full_recompute() {
    // A non-equality condition over columns the select list does not
    // materialize: the analyzer adds them as hidden wide payloads.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(10i64)),
        (0, 1, "g1", Some(10)),
        (1, 0, "g0", Some(20)),
        (1, 1, "g1", Some(5)),
    ];
    // The condition compares `v`, which the round mutations update, while the
    // materialized output only carries `g`.
    let output_columns = vec![
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "g".to_string(),
            name: "g".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "g".to_string(),
            name: "bg".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "v".to_string(),
            name: join_condition_column_name(JoinSide::Left, "v"),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "v".to_string(),
            name: join_condition_column_name(JoinSide::Right, "v"),
        },
    ];
    run_oracle_seeded(
        "thetahidden",
        2,
        schema.clone(),
        false,
        &seed,
        wide_keyed_join_view_schema_for(
            &schema,
            &schema,
            &keys,
            &keys,
            &keys,
            &output_columns,
        )
        .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.k, a.g, b.g AS bg FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         WHERE a.v < b.v",
        "SELECT a.k, a.g, b.g AS bg, a.k AS lpk, b.k AS rpk FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k WHERE a.op <> 'delete' \
         AND b.op <> 'delete' AND a.v < b.v",
        "SELECT k, g, bg, \"__left_pk_k\", \"__right_pk_k\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_distinct_matches_full_recompute() {
    // The multi-column distinct count recomputes its affected groups. The
    // reference cannot run the multi-argument aggregate (DataFusion does not
    // execute it), so it counts the equivalent concatenated tuples.
    let schema = source_schema();
    run_oracle(
        "multidistinct",
        1,
        distinct_agg_groups_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            "v",
            DistinctAggKind::Count,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, COUNT(DISTINCT v, k) FROM __SRC__ GROUP BY g",
        "SELECT g, COUNT(DISTINCT CAST(v AS VARCHAR) || '/' || CAST(k AS VARCHAR)) AS value \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY g",
        "SELECT g, value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_semi_anti_filters_matches_full_recompute() {
    // Filters on both sides of an EXISTS subquery.
    run_oracle(
        "semifilters",
        2,
        semi_anti_mv_schema_for(&source_schema(), &["k".to_string(), "g".to_string()])
            .unwrap(),
        vec!["k".to_string()],
        "SELECT k, g FROM __SRC__ f WHERE f.v > 10 \
         AND EXISTS (SELECT 1 FROM __SRC1__ d WHERE d.g = f.g AND d.v > 10)",
        "SELECT k, g FROM __SRC__ f WHERE f.op <> 'delete' AND f.v > 10 \
         AND EXISTS (SELECT 1 FROM __SRC1__ d \
                     WHERE d.op <> 'delete' AND d.g = f.g AND d.v > 10)",
        "SELECT k, g FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_intersect_matches_full_recompute() {
    // INTERSECT over unique, non-nullable tuples is maintained by the semi
    // join; the seeds make both sides share a tuple.
    let schema = source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(5i64)),
        (0, 1, "g1", Some(7)),
        (0, 2, "g2", Some(9)),
        (1, 0, "g0", Some(5)),
        (1, 1, "g1", Some(7)),
        (1, 2, "g2", Some(9)),
    ];
    let keys = vec!["k".to_string(), "v".to_string()];
    run_oracle_seeded(
        "intersect",
        2,
        schema.clone(),
        false,
        &seed,
        semi_anti_mv_schema_for(&schema, &keys).unwrap(),
        vec!["k".to_string()],
        "SELECT k, v FROM __SRC__ INTERSECT SELECT k, v FROM __SRC1__",
        "(SELECT k, v FROM __SRC__ WHERE op <> 'delete') \
         INTERSECT (SELECT k, v FROM __SRC1__ WHERE op <> 'delete')",
        "SELECT k, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_except_matches_full_recompute() {
    // EXCEPT over unique, non-nullable tuples is maintained by the anti join.
    let schema = source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(5i64)),
        (0, 1, "g1", Some(7)),
        (1, 0, "g0", Some(5)),
        (1, 1, "g2", Some(8)),
    ];
    let keys = vec!["k".to_string(), "v".to_string()];
    run_oracle_seeded(
        "except",
        2,
        schema.clone(),
        false,
        &seed,
        semi_anti_mv_schema_for(&schema, &keys).unwrap(),
        vec!["k".to_string()],
        "SELECT k, v FROM __SRC__ EXCEPT SELECT k, v FROM __SRC1__",
        "(SELECT k, v FROM __SRC__ WHERE op <> 'delete') \
         EXCEPT (SELECT k, v FROM __SRC1__ WHERE op <> 'delete')",
        "SELECT k, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_sum_matches_full_recompute() {
    // A global SUM/COUNT/AVG over the whole source: the single MV row is
    // recomputed on every refresh.
    run_oracle(
        "globalsum",
        1,
        avg_mv_schema_for(&source_schema(), &[], "v").unwrap(),
        Vec::new(),
        "SELECT SUM(v), COUNT(*), AVG(v) FROM __SRC__",
        "SELECT SUM(v) AS sum_v, COUNT(*) AS count_v, COUNT(v) AS nonnull, \
         AVG(v) AS avg_v FROM __SRC__ WHERE op <> 'delete'",
        "SELECT sum_v, count_v, \"__ivm_nonnull_count\", avg_v FROM __MV__ \
        ",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_min_matches_full_recompute() {
    // A global MIN over the whole source.
    run_oracle(
        "globalmin",
        1,
        min_max_mv_schema_for(&source_schema(), &[], "v", MinMaxKind::Min).unwrap(),
        Vec::new(),
        "SELECT MIN(v) FROM __SRC__",
        "SELECT MIN(v) AS value FROM __SRC__ WHERE op <> 'delete'",
        "SELECT \"value\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_distinct_matches_full_recompute() {
    // A global COUNT(DISTINCT v) over the whole source.
    run_oracle(
        "globaldistinct",
        1,
        distinct_agg_mv_schema_for(&source_schema(), &[], "v", DistinctAggKind::Count)
            .unwrap(),
        Vec::new(),
        "SELECT COUNT(DISTINCT v) FROM __SRC__",
        "SELECT COUNT(DISTINCT v) AS value FROM __SRC__ WHERE op <> 'delete'",
        "SELECT \"value\" FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_variance_matches_full_recompute() {
    // A global VAR_SAMP over the whole source.
    run_oracle(
        "globalvariance",
        1,
        variance_mv_schema_for(&source_schema(), &[], "v", VarianceKind::VarSamp)
            .unwrap(),
        Vec::new(),
        "SELECT VAR_SAMP(v) FROM __SRC__",
        "SELECT VAR_SAMP(v) AS variance_v FROM __SRC__ WHERE op <> 'delete'",
        "SELECT variance_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_median_matches_full_recompute() {
    // A global MEDIAN over the whole source.
    run_oracle(
        "globalmedian",
        1,
        median_mv_schema_for(&source_schema(), &[], "v").unwrap(),
        Vec::new(),
        "SELECT MEDIAN(v) FROM __SRC__",
        "SELECT MEDIAN(v) AS median_v FROM __SRC__ WHERE op <> 'delete'",
        "SELECT median_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_union_all_branches_matches_full_recompute() {
    // Three keyed sources unioned without deduplication.
    run_oracle(
        "unionallbranches",
        3,
        union_all_mv_schema_for(
            &union_output_schema_for(
                &source_schema(),
                &["k".to_string(), "g".to_string(), "v".to_string()],
                &[],
            )
            .unwrap(),
        )
        .unwrap(),
        vec![IVM_SOURCE_COLUMN.to_string(), "k".to_string()],
        "SELECT k, g, v FROM __SRC__ UNION ALL SELECT k, g, v FROM __SRC1__ \
         UNION ALL SELECT k, g, v FROM __SRC2__",
        "SELECT k, g, v, 0 AS __ivm_source FROM __SRC__ WHERE op <> 'delete' \
         UNION ALL SELECT k, g, v, 1 AS __ivm_source FROM __SRC1__ WHERE op <> 'delete' \
         UNION ALL SELECT k, g, v, 2 AS __ivm_source FROM __SRC2__ WHERE op <> 'delete'",
        "SELECT k, g, v, __ivm_source FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_union_distinct_branches_matches_full_recompute() {
    // Three keyed sources unioned with deduplication.
    run_oracle(
        "uniondistinctbranches",
        3,
        union_distinct_mv_schema_for(
            &union_output_schema_for(
                &source_schema(),
                &["k".to_string(), "g".to_string(), "v".to_string()],
                &[],
            )
            .unwrap(),
        ),
        vec!["k".to_string(), "g".to_string(), "v".to_string()],
        "SELECT k, g, v FROM __SRC__ UNION SELECT k, g, v FROM __SRC1__ \
         UNION SELECT k, g, v FROM __SRC2__",
        "SELECT k, g, v, count(*) AS count_v FROM (SELECT k, g, v FROM __SRC__ \
         WHERE op <> 'delete' UNION ALL SELECT k, g, v FROM __SRC1__ WHERE op <> 'delete' \
         UNION ALL SELECT k, g, v FROM __SRC2__ WHERE op <> 'delete') t GROUP BY k, g, v",
        "SELECT k, g, v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_string_agg_matches_full_recompute() {
    // A global STRING_AGG over the whole source.
    run_oracle(
        "globalstringagg",
        1,
        string_agg_mv_schema_for(&source_schema(), &[], "g").unwrap(),
        Vec::new(),
        "SELECT STRING_AGG(g, ',' ORDER BY k) FROM __SRC__",
        "SELECT STRING_AGG(g, ',' ORDER BY k) AS string_agg_g FROM __SRC__ \
         WHERE op <> 'delete'",
        "SELECT string_agg_g FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_array_agg_matches_full_recompute() {
    // A global ARRAY_AGG over the whole source.
    run_oracle(
        "globalarrayagg",
        1,
        array_agg_mv_schema_for(&source_schema(), &[], "v").unwrap(),
        Vec::new(),
        "SELECT ARRAY_AGG(v ORDER BY k) FROM __SRC__",
        "SELECT ARRAY_AGG(v ORDER BY k) AS array_agg_v FROM __SRC__ \
         WHERE op <> 'delete'",
        "SELECT array_agg_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_matches_full_recompute() {
    // A ROLLUP over one key: the per-group rows and the grand total share the
    // MV, distinguished by the grouping index.
    run_oracle(
        "groupingsets",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            Some("v"),
            None,
            false,
            &[],
            &[],
        )
        .unwrap(),
        vec!["__ivm_grouping".to_string(), "g".to_string()],
        "SELECT g, SUM(v), COUNT(*) FROM __SRC__ GROUP BY ROLLUP(g)",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY ROLLUP(g)",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_bool_agg_matches_full_recompute() {
    // A grouped BOOL_AND over a derived boolean expression, recomputed from
    // the affected groups.
    run_oracle(
        "boolagg",
        1,
        bool_agg_groups_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            None,
            Some("(v > 1)"),
            BoolAggKind::BoolAnd,
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, BOOL_AND(v > 1) FROM __SRC__ WHERE v > 10 GROUP BY g",
        "SELECT g, BOOL_AND(v > 1) AS flag FROM __SRC__ \
         WHERE op <> 'delete' AND v > 10 GROUP BY g",
        "SELECT g, bool_and_value FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_quantified_comparisons_match_full_recompute() {
    // The non-`IN` quantifiers keep the three-valued filter semantics: the
    // analyzer rewrites them into EXISTS predicates while the reference uses
    // DataFusion's native quantifier evaluation, with NULL values in play.
    let schema = nullable_source_schema();
    let left: &[SeedRow] = &[
        (0, 1, "g0", Some(10)),
        (0, 2, "g1", Some(50)),
        (0, 3, "g2", Some(80)),
    ];
    let null_right: &[SeedRow] = &[
        (1, 1, "g0", Some(20)),
        (1, 2, "g1", Some(60)),
        (1, 3, "g2", None),
    ];
    let high_right: &[SeedRow] = &[
        (1, 1, "g0", Some(90)),
        (1, 2, "g1", Some(70)),
        (1, 3, "g2", Some(60)),
    ];
    let low_right: &[SeedRow] = &[
        (1, 1, "g0", Some(20)),
        (1, 2, "g1", None),
        (1, 3, "g2", Some(30)),
    ];
    let correlated_right: &[SeedRow] = &[
        (1, 1, "g0", Some(5)),
        (1, 2, "g1", Some(20)),
        (1, 3, "g2", Some(70)),
    ];
    let cases: &[(&str, &str, &[SeedRow])] = &[
        ("quantgtany", "v > ANY (SELECT v FROM __SRC1__)", null_right),
        (
            "quantgeany",
            "v >= ANY (SELECT v FROM __SRC1__)",
            null_right,
        ),
        ("quantltall", "v < ALL (SELECT v FROM __SRC1__)", high_right),
        (
            "quantleall",
            "v <= ALL (SELECT v FROM __SRC1__)",
            high_right,
        ),
        (
            "quantnotgtany",
            "NOT (v > ANY (SELECT v FROM __SRC1__))",
            high_right,
        ),
        (
            "quantnotleall",
            "NOT (v <= ALL (SELECT v FROM __SRC1__))",
            low_right,
        ),
        (
            "quantcorrelated",
            "v > ANY (SELECT v FROM __SRC1__ WHERE __SRC1__.g = __SRC__.g)",
            correlated_right,
        ),
    ];
    for (tag, predicate, right) in cases {
        let definition = format!("SELECT k FROM __SRC__ WHERE {predicate}");
        let reference = definition.clone();
        let mut seeds = left.to_vec();
        seeds.extend_from_slice(right);
        run_oracle_seeded(
            tag,
            2,
            schema.clone(),
            true,
            &seeds,
            semi_anti_mv_schema_for(&schema, &["k".to_string()]).unwrap(),
            vec!["k".to_string()],
            &definition,
            &reference,
            "SELECT k FROM __MV__",
        )
        .await;
    }
}

#[test_log::test(tokio::test)]
async fn oracle_quantified_in_equivalents_match_full_recompute() {
    // `= ANY` is maintained as `IN` and `<> ALL` as `NOT IN`; the reference
    // uses the standard form, so the oracle checks the equivalence itself.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    for (tag, quantifier, predicate) in [
        ("quantany", "= ANY", "IN"),
        ("quantall", "<> ALL", "NOT IN"),
    ] {
        let definition = format!(
            "SELECT k FROM __SRC__ WHERE k {quantifier} (SELECT k FROM __SRC1__)"
        );
        let reference = format!(
            "SELECT k FROM (SELECT k FROM __SRC__ WHERE op <> 'delete') \
             WHERE k {predicate} \
             (SELECT k FROM (SELECT k FROM __SRC1__ WHERE op <> 'delete'))"
        );
        run_oracle_seeded(
            tag,
            2,
            schema.clone(),
            false,
            &[
                (0, 1, "g0", Some(10)),
                (0, 2, "g0", Some(20)),
                (0, 3, "g0", Some(30)),
                (1, 1, "g0", Some(15)),
                (1, 2, "g0", Some(25)),
                (1, 3, "g0", Some(35)),
            ],
            semi_anti_mv_schema_for(&schema, &keys).unwrap(),
            keys.clone(),
            &definition,
            &reference,
            "SELECT k FROM __MV__",
        )
        .await;
    }
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_plain_keys_matches_full_recompute() {
    // A plain key mixed into GROUPING SETS: the planner normalizes it to the
    // cross-product member sets, which the view maintains.
    run_oracle(
        "groupsetsplain",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string(), "v".to_string()],
            &[],
            Some("v"),
            None,
            false,
            &[],
            &[],
        )
        .unwrap(),
        vec![
            "__ivm_grouping".to_string(),
            "g".to_string(),
            "v".to_string(),
        ],
        "SELECT g, v, SUM(v), COUNT(*) FROM __SRC__ \
         GROUP BY g, GROUPING SETS ((v), ())",
        "SELECT g, v, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g, GROUPING SETS ((v), ())",
        "SELECT g, v, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_having_computed_matches_full_recompute() {
    // A computed HAVING predicate over the aggregate outputs.
    run_oracle(
        "havingcomputed",
        1,
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE v > 30 GROUP BY g HAVING SUM(v) * 2 > 120",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 30 GROUP BY g HAVING SUM(v) * 2 > 120",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_cube_matches_full_recompute() {
    // A CUBE over two keys: detail rows, both per-key subtotals and the grand
    // total share the MV.
    run_oracle(
        "groupingsetscube",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string(), "v".to_string()],
            &[],
            Some("v"),
            None,
            false,
            &[],
            &[],
        )
        .unwrap(),
        vec![
            "__ivm_grouping".to_string(),
            "g".to_string(),
            "v".to_string(),
        ],
        "SELECT g, v, SUM(v), COUNT(*) FROM __SRC__ GROUP BY CUBE(g, v)",
        "SELECT g, v, SUM(v) AS sum_v, COUNT(*) AS count_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY CUBE(g, v)",
        "SELECT g, v, sum_v, count_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_having_matches_full_recompute() {
    // A ROLLUP with AVG and a HAVING over the SUM: groups crossing the
    // threshold appear and disappear.
    run_oracle(
        "groupingsetshaving",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            Some("v"),
            None,
            true,
            &[],
            &[],
        )
        .unwrap(),
        vec!["__ivm_grouping".to_string(), "g".to_string()],
        "SELECT g, SUM(v), AVG(v) FROM __SRC__ GROUP BY ROLLUP(g) \
         HAVING SUM(v) > 50",
        "SELECT g, SUM(v) AS sum_v, AVG(v) AS avg_v FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY ROLLUP(g) HAVING SUM(v) > 50",
        "SELECT g, sum_v, avg_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_approx_distinct_matches_full_recompute() {
    // The sketch update is order independent, so every recomputed group
    // matches DataFusion's full recompute exactly.
    run_oracle(
        "approxdistinct",
        1,
        approx_distinct_mv_schema_for(&source_schema(), &["g".to_string()], "v").unwrap(),
        vec!["g".to_string()],
        "SELECT g, APPROX_DISTINCT(v) FROM __SRC__ WHERE v > 10 GROUP BY g",
        "SELECT g, APPROX_DISTINCT(v) AS approx_distinct_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 10 GROUP BY g",
        "SELECT g, approx_distinct_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_approx_percentile_matches_full_recompute() {
    // The percentile sketch update is order independent, so every recomputed
    // group matches DataFusion's full recompute.
    run_oracle(
        "approxpercentile",
        1,
        approx_percentile_mv_schema_for(&source_schema(), &["g".to_string()], "v")
            .unwrap(),
        vec!["g".to_string()],
        "SELECT g, APPROX_PERCENTILE_CONT(v, 0.5) FROM __SRC__ WHERE v > 10 \
         GROUP BY g",
        "SELECT g, APPROX_PERCENTILE_CONT(v, 0.5) AS approx_percentile_cont_v \
         FROM __SRC__ WHERE op <> 'delete' AND v > 10 GROUP BY g",
        "SELECT g, approx_percentile_cont_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
#[allow(clippy::type_complexity)]
async fn oracle_computed_aggs_matches_full_recompute() {
    // Every deterministic scalar aggregate recomputes the affected groups, so
    // a refresh (and a rebuild) matches the full recompute.
    let column = |name: &str| ComputedAggArg {
        column: Some(name.to_string()),
        expr: None,
    };
    let cases: Vec<(
        &str,
        &str,
        ComputedAggResult,
        Vec<ComputedAggArg>,
        Option<&str>,
        &str,
    )> = vec![
        (
            "bitand",
            "BIT_AND(v)",
            ComputedAggResult::Value,
            vec![column("v")],
            None,
            "bit_and_v",
        ),
        (
            "bitor",
            "BIT_OR(v)",
            ComputedAggResult::Value,
            vec![column("v")],
            None,
            "bit_or_v",
        ),
        (
            "bitxor",
            "BIT_XOR(v)",
            ComputedAggResult::Value,
            vec![column("v")],
            None,
            "bit_xor_v",
        ),
        (
            "corr",
            "CORR(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "corr_v_k",
        ),
        (
            "covarsamp",
            "COVAR_SAMP(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "covar_samp_v_k",
        ),
        (
            "covarpop",
            "COVAR_POP(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "covar_pop_v_k",
        ),
        (
            "regrslope",
            "REGR_SLOPE(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_slope_v_k",
        ),
        (
            "regrintercept",
            "REGR_INTERCEPT(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_intercept_v_k",
        ),
        (
            "regrcount",
            "REGR_COUNT(v, k)",
            ComputedAggResult::UInt64,
            vec![column("v"), column("k")],
            None,
            "regr_count_v_k",
        ),
        (
            "regrr2",
            "REGR_R2(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_r2_v_k",
        ),
        (
            "regravgx",
            "REGR_AVGX(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_avgx_v_k",
        ),
        (
            "regravgy",
            "REGR_AVGY(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_avgy_v_k",
        ),
        (
            "regrsxx",
            "REGR_SXX(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_sxx_v_k",
        ),
        (
            "regrsyy",
            "REGR_SYY(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_syy_v_k",
        ),
        (
            "regrsxy",
            "REGR_SXY(v, k)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            None,
            "regr_sxy_v_k",
        ),
        (
            "pctcont",
            "PERCENTILE_CONT(v, 0.5)",
            ComputedAggResult::Float64,
            vec![column("v")],
            Some("0.5"),
            "percentile_cont_v",
        ),
        (
            "approxmedian",
            "APPROX_MEDIAN(v)",
            ComputedAggResult::Float64,
            vec![column("v")],
            None,
            "approx_median_v",
        ),
        (
            "pctweighted",
            "APPROX_PERCENTILE_CONT_WITH_WEIGHT(v, k, 0.5)",
            ComputedAggResult::Float64,
            vec![column("v"), column("k")],
            Some("0.5"),
            "approx_percentile_cont_with_weight_v_k",
        ),
    ];
    for (tag, call, result, args, _percentile, column_name) in cases {
        let definition = format!("SELECT g, {call} FROM __SRC__ WHERE v > 10 GROUP BY g");
        let reference = format!(
            "SELECT g, {call} AS {column_name} FROM __SRC__ \
             WHERE op <> 'delete' AND v > 10 GROUP BY g"
        );
        let query = format!("SELECT g, {column_name} FROM __MV__");
        run_oracle(
            tag,
            1,
            computed_agg_mv_schema_for(
                &source_schema(),
                &["g".to_string()],
                &[],
                column_name,
                result,
                args.first(),
            )
            .unwrap(),
            vec!["g".to_string()],
            &definition,
            &reference,
            &query,
        )
        .await;
    }
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_grouping_matches_full_recompute() {
    // GROUPING(key) columns follow the grouping sets: 0 for the sets that
    // group by the key and 1 for the sets that aggregate it away.
    run_oracle(
        "groupingsetsgrouping",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            Some("v"),
            None,
            false,
            &[GroupingColumn {
                key: 0,
                name: "is_total".to_string(),
            }],
            &[],
        )
        .unwrap(),
        vec!["__ivm_grouping".to_string(), "g".to_string()],
        "SELECT g, GROUPING(g) AS is_total, SUM(v) FROM __SRC__ \
         WHERE v > 10 GROUP BY ROLLUP(g)",
        "SELECT g, GROUPING(g) AS is_total, SUM(v) AS sum_v FROM __SRC__ \
         WHERE op <> 'delete' AND v > 10 GROUP BY ROLLUP(g)",
        "SELECT g, is_total, sum_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_wide_inner_join_matches_full_recompute() {
    // A wide inner join materializes several columns per side under their
    // select names, plus the hidden pair identities.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(50i64)),
        (0, 1, "g1", Some(5)),
        (1, 0, "g0", Some(70)),
        (1, 1, "g1", Some(80)),
    ];
    let output_columns = vec![
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "v".to_string(),
            name: "lv".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "g".to_string(),
            name: "lg".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "v".to_string(),
            name: "rv".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "g".to_string(),
            name: "rg".to_string(),
        },
    ];
    run_oracle_seeded(
        "widejoin",
        2,
        schema.clone(),
        false,
        &seed,
        wide_keyed_join_view_schema_for(
            &schema,
            &schema,
            &keys,
            &keys,
            &keys,
            &output_columns,
        )
        .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.k, a.v AS lv, a.g AS lg, b.v AS rv, b.g AS rg FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k WHERE a.v > 10",
        "SELECT a.k, a.v AS lv, a.g AS lg, b.v AS rv, b.g AS rg, a.k AS lpk, \
         b.k AS rpk FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         WHERE a.op <> 'delete' AND b.op <> 'delete' AND a.v > 10",
        "SELECT k, lv, lg, rv, rg, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_join_matches_full_recompute() {
    // A three-way keyed inner join; a refresh recomputes the current matches
    // of every changed row's identity and rewrites its tuples.
    let schema = source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(0i64)),
        (0, 1, "g1", Some(1)),
        (1, 0, "g0", Some(2)),
        (1, 2, "g2", Some(3)),
        (2, 0, "g9", Some(4)),
        (2, 1, "g9", Some(5)),
    ];
    let columns = vec![
        MultiJoinColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        MultiJoinColumn {
            source: 0,
            column: "v".to_string(),
            name: "av".to_string(),
        },
        MultiJoinColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        MultiJoinColumn {
            source: 2,
            column: "g".to_string(),
            name: "cg".to_string(),
        },
    ];
    let primary_keys = vec![
        vec!["k".to_string()],
        vec!["k".to_string()],
        vec!["k".to_string()],
    ];
    run_oracle_seeded(
        "multijoin",
        3,
        schema.clone(),
        false,
        &seed,
        multi_join_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &primary_keys,
            &columns,
        )
        .unwrap(),
        multi_join_primary_keys(&primary_keys),
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg FROM __SRC__ a \
         JOIN __SRC1__ b ON a.k = b.k JOIN __SRC2__ c ON b.k = c.k",
        "SELECT a.k, a.v AS av, b.v AS bv, c.g AS cg, a.k AS p0, b.k AS p1, \
         c.k AS p2 FROM __SRC__ a JOIN __SRC1__ b ON a.k = b.k \
         JOIN __SRC2__ c ON b.k = c.k \
         WHERE a.op <> 'delete' AND b.op <> 'delete' AND c.op <> 'delete'",
        "SELECT k, av, bv, cg, \"__pk0_k\", \"__pk1_k\", \"__pk2_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_wide_left_join_matches_full_recompute() {
    // A pair-keyed wide left join: the right side is not keyed by the join
    // key, so the output is keyed by both row identities and unmatched left
    // rows keep NULL right outputs.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    let seed = vec![
        (0usize, 0i64, "g0", Some(0i64)),
        (0, 1, "g1", Some(1)),
        (0, 2, "g2", Some(2)),
        (1, 0, "g0", Some(0)),
        (1, 2, "g2", Some(5)),
    ];
    let output_columns = vec![
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "g".to_string(),
            name: "lg".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Left,
            column: "k".to_string(),
            name: "lk".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "g".to_string(),
            name: "bg".to_string(),
        },
        JoinOutputColumn {
            side: JoinSide::Right,
            column: "k".to_string(),
            name: "bk".to_string(),
        },
    ];
    run_oracle_seeded(
        "wideleft",
        2,
        schema.clone(),
        false,
        &seed,
        wide_outer_join_view_schema_for(
            &schema,
            &schema,
            &keys,
            &keys,
            &["v".to_string()],
            &output_columns,
        )
        .unwrap(),
        keyed_join_output_primary_keys(&keys, &keys),
        "SELECT a.v, a.g AS lg, a.k AS lk, b.g AS bg, b.k AS bk FROM __SRC__ a \
         LEFT JOIN __SRC1__ b ON a.v = b.v",
        "SELECT a.v, a.g AS lg, a.k AS lk, b.g AS bg, b.k AS bk, a.k AS lpk, \
         b.k AS rpk FROM __SRC__ a LEFT JOIN __SRC1__ b ON a.v = b.v \
         WHERE a.op <> 'delete' AND (b.op IS NULL OR b.op <> 'delete')",
        "SELECT v, lg, lk, bg, bk, \"__left_pk_k\", \"__right_pk_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_cross_join_matches_full_recompute() {
    // A keyless three-way chain: every combination of the current rows, keyed
    // by all three row identities.
    let schema = source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(0i64)),
        (0, 1, "g1", Some(1)),
        (1, 0, "g0", Some(2)),
        (2, 0, "g9", Some(3)),
    ];
    let columns = vec![
        MultiJoinColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        MultiJoinColumn {
            source: 1,
            column: "k".to_string(),
            name: "bk".to_string(),
        },
        MultiJoinColumn {
            source: 2,
            column: "g".to_string(),
            name: "cg".to_string(),
        },
    ];
    let primary_keys = vec![
        vec!["k".to_string()],
        vec!["k".to_string()],
        vec!["k".to_string()],
    ];
    run_oracle_seeded(
        "multicross",
        3,
        schema.clone(),
        false,
        &seed,
        multi_join_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &primary_keys,
            &columns,
        )
        .unwrap(),
        multi_join_primary_keys(&primary_keys),
        "SELECT a.k AS k, b.k AS bk, c.g AS cg FROM __SRC__ a, __SRC1__ b, __SRC2__ c",
        "SELECT a.k AS k, b.k AS bk, c.g AS cg, a.k AS p0, b.k AS p1, \
         c.k AS p2 FROM __SRC__ a, __SRC1__ b, __SRC2__ c \
         WHERE a.op <> 'delete' AND b.op <> 'delete' AND c.op <> 'delete'",
        "SELECT k, bk, cg, \"__pk0_k\", \"__pk1_k\", \"__pk2_k\" \
         FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_mixed_aggregates_matches_full_recompute() {
    // A mixed SUM/MIN/MAX/COUNT statement, recomputed from the affected
    // groups.
    let schema = source_schema();
    run_oracle(
        "mixedaggs",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("min_v".to_string(), DataType::Int64),
                ("max_v".to_string(), DataType::Int64),
                ("count".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS s, MIN(v) AS mn, MAX(v) AS mx, COUNT(*) AS c \
         FROM __SRC__ WHERE v > 10 GROUP BY g",
        "SELECT g, SUM(v) AS sum_v, MIN(v) AS min_v, MAX(v) AS max_v, \
         COUNT(*) AS \"count\" FROM __SRC__ WHERE op <> 'delete' AND v > 10 \
         GROUP BY g",
        "SELECT g, sum_v, min_v, max_v, \"count\" FROM __MV__ \
        ",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_plain_sum_multi_agg_uses_keyed_state() {
    let schema = source_schema();
    run_oracle(
        "multiaggstate",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("sum_k".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS s1, SUM(k) AS s2 FROM __SRC__ GROUP BY g",
        "SELECT g, SUM(v) AS s1, SUM(k) AS s2 FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, sum_k FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_filtered_conditional_sum_multi_agg_uses_keyed_state() {
    let schema = source_schema();
    run_oracle(
        "filteredconditionalstate",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_value".to_string(), DataType::Int64),
                ("sum_v".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(CASE WHEN k = 1 THEN v ELSE 0 END) AS s1, SUM(v) AS s2 \
         FROM __SRC__ WHERE v > 10 GROUP BY g",
        "SELECT g, SUM(CASE WHEN k = 1 THEN v ELSE 0 END) AS s1, SUM(v) AS s2 \
         FROM __SRC__ WHERE op <> 'delete' AND v > 10 GROUP BY g",
        "SELECT g, sum_value, sum_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_computed_aggregate_outputs_match_full_recompute() {
    // A computed select expression above an aggregate (`SUM(v) * 2`): the raw
    // aggregate column stays materialized and the expression is recomputed
    // with the affected groups.
    let schema = source_schema();
    run_oracle(
        "computedagg",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("s2".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) * 2 AS s2 FROM __SRC__ GROUP BY g",
        "SELECT g, SUM(v) AS sum_v, SUM(v) * 2 AS s2 FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, s2 FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_single_sided_left_join_matches_full_recompute() {
    // The right side is keyed by the join keys, so the LEFT join keeps every
    // left row once; selecting only the left columns is the left table and
    // the view does not watch the right source.
    let schema = source_schema();
    run_oracle_seeded(
        "singlesidedleft",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 3, "g1", Some(7)),
        ],
        row_mv_schema_for(
            &schema,
            &["k".to_string(), "g".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT a.k, a.g, a.v FROM __SRC__ a LEFT JOIN __SRC1__ b \
         ON a.k = b.k",
        "SELECT a.k, a.g, a.v FROM __SRC__ a LEFT JOIN __SRC1__ b \
         ON a.k = b.k AND b.op <> 'delete' WHERE a.op <> 'delete'",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_derived_computed_aggregate_matches_full_recompute() {
    // A computed output over a derived aggregate table: the outer projection
    // is composed into the inner one, so the raw aggregate and the computed
    // column are materialized like the direct form.
    let schema = source_schema();
    run_oracle(
        "derivedcomputedagg",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("s2".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, s * 2 AS s2 FROM \
         (SELECT g, SUM(v) AS s FROM __SRC__ GROUP BY g) t",
        "SELECT g, SUM(v) AS sum_v, SUM(v) * 2 AS s2 FROM __SRC__ \
         WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, s2 FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_derived_computed_projection_matches_full_recompute() {
    // A computed select list over a derived computed projection: the outer
    // expression is substituted into the inner one.
    let schema = source_schema();
    run_oracle(
        "derivedcomputedrow",
        1,
        row_expr_mv_schema_for(
            &schema,
            &["k".to_string(), "v2".to_string()],
            &["k".to_string(), "((v + 1) * 2)".to_string()],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT k, v1 * 2 AS v2 FROM (SELECT k, v + 1 AS v1 FROM __SRC__) t",
        "SELECT k, (v + 1) * 2 AS v2 FROM __SRC__ WHERE op <> 'delete'",
        "SELECT k, v2 FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_computed_aggregate_having_matches_full_recompute() {
    // HAVING references the raw aggregate column while the computed outputs
    // cover a count and a sum expression.
    let schema = source_schema();
    run_oracle(
        "computedagghav",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("count".to_string(), DataType::Int64),
                ("s2".to_string(), DataType::Int64),
                ("c2".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT g, SUM(v) * 2 AS s2, COUNT(*) + 1 AS c2 FROM __SRC__ \
         GROUP BY g HAVING SUM(v) > 0",
        "SELECT g, SUM(v) AS sum_v, COUNT(*) AS \"count\", SUM(v) * 2 AS s2, \
         COUNT(*) + 1 AS c2 FROM __SRC__ WHERE op <> 'delete' GROUP BY g \
         HAVING SUM(v) > 0",
        "SELECT g, sum_v, \"count\", s2, c2 FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_global_computed_aggregate_matches_full_recompute() {
    // A global computed aggregate: the single MV row holds the raw statistic
    // and its computed output.
    let schema = source_schema();
    run_oracle(
        "computedaggglobal",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &[],
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("s2".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        Vec::new(),
        "SELECT SUM(v) * 2 AS s2 FROM __SRC__",
        "SELECT SUM(v) AS sum_v, SUM(v) * 2 AS s2 FROM __SRC__ \
         WHERE op <> 'delete'",
        "SELECT sum_v, s2 FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_distinct_on_matches_full_recompute() {
    // `DISTINCT ON (g) ... ORDER BY g, v DESC` picks the first row per group;
    // the primary key breaks ties, so the pick is deterministic.
    let schema = source_schema();
    run_oracle(
        "distincton",
        1,
        multi_agg_mv_schema_for(
            &schema,
            &["g".to_string()],
            &[],
            &[("first_value_v".to_string(), DataType::Int64)],
        )
        .unwrap(),
        vec!["g".to_string()],
        "SELECT DISTINCT ON (g) g, v FROM __SRC__ ORDER BY g, v DESC",
        "SELECT g, first_value(v ORDER BY v DESC NULLS FIRST, k) AS first_value_v \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY g",
        "SELECT g, first_value_v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_mixed_aggregates_matches_full_recompute() {
    // A ROLLUP with mixed aggregates (SUM/MIN/COUNT) recomputed per set.
    run_oracle(
        "groupingsetsmix",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string()],
            &[],
            None,
            None,
            false,
            &[],
            &[
                ("sum_v".to_string(), DataType::Int64),
                ("min_v".to_string(), DataType::Int64),
                ("count".to_string(), DataType::Int64),
            ],
        )
        .unwrap(),
        vec!["__ivm_grouping".to_string(), "g".to_string()],
        "SELECT g, SUM(v), MIN(v), COUNT(*) FROM __SRC__ WHERE v > 10 \
         GROUP BY ROLLUP(g)",
        "SELECT g, SUM(v) AS sum_v, MIN(v) AS min_v, COUNT(*) AS \"count\" \
         FROM __SRC__ WHERE op <> 'delete' AND v > 10 GROUP BY ROLLUP(g)",
        "SELECT g, sum_v, min_v, \"count\" FROM __MV__ \
        ",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_scalar_subquery_matches_full_recompute() {
    // The view keeps the rows of source 0 above the average of source 1, and
    // watches both tables: a change to either re-evaluates the affected rows.
    run_oracle_seeded(
        "scalarsub",
        2,
        source_schema(),
        false,
        &[
            (0, 1, "a", Some(10)),
            (0, 2, "a", Some(30)),
            (0, 3, "b", Some(20)),
            (1, 9, "x", Some(15)),
        ],
        row_mv_schema_for(
            &source_schema(),
            &["k".to_string(), "g".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT k, g, v FROM __SRC0__ WHERE v > (SELECT avg(v) FROM __SRC1__)",
        "SELECT k, g, v FROM __SRC0__ WHERE op <> 'delete' \
         AND v > (SELECT avg(v) FROM __SRC1__ WHERE op <> 'delete')",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_correlated_count_matches_full_recompute() {
    // A correlated COUNT comparison: a key with no rows in the other source
    // counts 0 (the empty-set result), so its rows may still match.
    let schema = nullable_source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(10)),
        (0, 1, "g1", None),
        (0, 2, "g0", Some(20)),
        (1, 0, "g0", Some(1)),
        (1, 1, "g1", Some(2)),
        (1, 3, "g2", Some(30)),
    ];
    run_oracle_seeded(
        "corrcount",
        2,
        schema.clone(),
        true,
        &seed,
        semi_anti_mv_schema_for(
            &schema,
            &["k".to_string(), "g".to_string(), "v".to_string()],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT k, g, v FROM __SRC__ s \
         WHERE v > (SELECT count(u.v) FROM __SRC1__ u WHERE u.k = s.k)",
        "SELECT k, g, v FROM __SRC__ s WHERE s.op <> 'delete' AND v > \
         (SELECT count(u.v) FROM __SRC1__ u WHERE u.k = s.k AND u.op <> 'delete')",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_grouping_sets_expression_keys_matches_full_recompute() {
    // A ROLLUP over one plain key and one computed key.
    run_oracle(
        "gsexpr",
        1,
        grouping_sets_mv_schema_for(
            &source_schema(),
            &["g".to_string(), "bucket".to_string()],
            &["g".to_string(), "(v % 10)".to_string()],
            Some("v"),
            None,
            false,
            &[],
            &[],
        )
        .unwrap(),
        vec![
            "__ivm_grouping".to_string(),
            "g".to_string(),
            "bucket".to_string(),
        ],
        "SELECT g, v % 10 AS bucket, SUM(v), COUNT(*) FROM __SRC__ \
         GROUP BY ROLLUP(g, bucket)",
        "SELECT g, v % 10 AS bucket, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY ROLLUP(g, bucket)",
        "SELECT g, bucket, sum_v, count_v FROM __MV__ \
        ",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_intersect_nullable_matches_full_recompute() {
    // INTERSECT over a NULL-capable tuple: NULL matches NULL.
    let schema = nullable_source_schema();
    let seed = vec![
        (0usize, 0i64, "g0", Some(5i64)),
        (0, 1, "g1", None),
        (0, 2, "g2", Some(9)),
        (1, 0, "g0", Some(5)),
        (1, 1, "g1", None),
        (1, 2, "g2", Some(9)),
    ];
    let keys = vec!["k".to_string(), "v".to_string()];
    run_oracle_seeded(
        "intersectnull",
        2,
        schema.clone(),
        true,
        &seed,
        semi_anti_mv_schema_for(&schema, &keys).unwrap(),
        vec!["k".to_string()],
        "SELECT k, v FROM __SRC__ INTERSECT SELECT k, v FROM __SRC1__",
        "(SELECT k, v FROM __SRC__ WHERE op <> 'delete') \
         INTERSECT (SELECT k, v FROM __SRC1__ WHERE op <> 'delete')",
        "SELECT k, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_correlated_scalar_matches_full_recompute() {
    // The threshold is the per-key average of the other table.
    let schema = source_schema();
    let keys = vec!["k".to_string(), "g".to_string(), "v".to_string()];
    run_oracle_seeded(
        "corrscalar",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
        ],
        semi_anti_mv_schema_for(&schema, &keys).unwrap(),
        vec!["k".to_string()],
        "SELECT k, g, v FROM __SRC0__ s WHERE s.v > \
         (SELECT avg(u.v) FROM __SRC1__ u WHERE u.k = s.k)",
        "SELECT s.k, s.g, s.v FROM __SRC0__ s \
         WHERE s.op <> 'delete' AND s.v > \
         (SELECT avg(u.v) FROM __SRC1__ u WHERE u.op <> 'delete' AND u.k = s.k)",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_aggregate_correlated_scalar_matches_full_recompute() {
    // The threshold is one expression over two aggregates of the other table.
    let schema = source_schema();
    let keys = vec!["k".to_string(), "g".to_string(), "v".to_string()];
    run_oracle_seeded(
        "multicorrscalar",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (0, 3, "g0", Some(60)),
            (1, 1, "g0", Some(0)),
            (1, 2, "g0", Some(0)),
        ],
        semi_anti_mv_schema_for(&schema, &keys).unwrap(),
        vec!["k".to_string()],
        "SELECT k, g, v FROM __SRC0__ s WHERE s.v > \
         (SELECT sum(u.v) + max(u.v) FROM __SRC1__ u WHERE u.k = s.k)",
        "SELECT s.k, s.g, s.v FROM __SRC0__ s \
         WHERE s.op <> 'delete' AND s.v > \
         (SELECT sum(u.v) + max(u.v) FROM __SRC1__ u \
          WHERE u.op <> 'delete' AND u.k = s.k)",
        "SELECT k, g, v FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_left_aggregate_matches_full_recompute() {
    // Every left row carries the per-key average of the other table.
    let schema = source_schema();
    let keys = vec!["k".to_string(), "g".to_string(), "v".to_string()];
    run_oracle_seeded(
        "leftagg",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
        ],
        left_aggregate_mv_schema_for(&schema, &keys, "m", &DataType::Float64).unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, s.g, s.v, (SELECT avg(u.v) FROM __SRC1__ u WHERE u.k = s.k) AS m \
         FROM __SRC0__ s",
        "SELECT s.k, s.g, s.v, \
                (SELECT avg(u.v) FROM __SRC1__ u \
                 WHERE u.op <> 'delete' AND u.k = s.k) AS m \
         FROM __SRC0__ s WHERE s.op <> 'delete'",
        "SELECT k, g, v, m FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_select_list_count_distinct_matches_full_recompute() {
    // The select-list COUNT(DISTINCT) is planned as two aggregate levels; the
    // view counts the distinct column per key.
    let schema = source_schema();
    let keys = vec!["k".to_string(), "g".to_string(), "v".to_string()];
    run_oracle_seeded(
        "selectcountdistinct",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
        ],
        left_aggregate_mv_schema_for(&schema, &keys, "c", &DataType::Int64).unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, s.g, s.v, \
         (SELECT count(distinct u.v) FROM __SRC1__ u WHERE u.k = s.k) AS c \
         FROM __SRC0__ s",
        "SELECT s.k, s.g, s.v, \
         (SELECT count(distinct u.v) FROM __SRC1__ u \
          WHERE u.op <> 'delete' AND u.k = s.k) AS c \
         FROM __SRC0__ s WHERE s.op <> 'delete'",
        "SELECT k, g, v, c FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_select_list_count_distinct_outputs_match_full_recompute() {
    // A computation over the distinct count: the value stays the count and
    // the output expression computes on it (a missing key counts zero).
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    run_oracle_seeded(
        "selectcountdistinctout",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
        ],
        left_aggregate_mv_schema_with_outputs(
            &schema,
            &keys,
            "__ivm_agg",
            &DataType::Int64,
            &[("c".to_string(), DataType::Int64)],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, \
         (SELECT count(distinct u.v) + 1 FROM __SRC1__ u WHERE u.k = s.k) AS c \
         FROM __SRC0__ s",
        "SELECT s.k, \
         (SELECT count(distinct u.v) + 1 FROM __SRC1__ u \
          WHERE u.op <> 'delete' AND u.k = s.k) AS c \
         FROM __SRC0__ s WHERE s.op <> 'delete'",
        "SELECT k, c FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_multi_aggregate_left_aggregate_matches_full_recompute() {
    // The scalar value is an expression over two aggregates of the other
    // table, and the select list computes on it.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    run_oracle_seeded(
        "multileftagg",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
            (1, 3, "g0", Some(70)),
        ],
        left_aggregate_mv_schema_with_outputs(
            &schema,
            &keys,
            "__ivm_agg",
            &DataType::Int64,
            &[("m".to_string(), DataType::Int64)],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, \
         (SELECT sum(u.v) + max(u.v) FROM __SRC1__ u WHERE u.k = s.k) * 2 + 1 \
         AS m FROM __SRC0__ s",
        "SELECT s.k, \
         (SELECT sum(u.v) + max(u.v) FROM __SRC1__ u \
          WHERE u.op <> 'delete' AND u.k = s.k) * 2 + 1 AS m \
         FROM __SRC0__ s WHERE s.op <> 'delete'",
        "SELECT k, m FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_left_aggregate_outputs_match_full_recompute() {
    // A computed select-list expression over the per-key aggregate: the view
    // carries the raw value internally and the computed column.
    let schema = source_schema();
    let keys = vec!["k".to_string()];
    run_oracle_seeded(
        "leftaggout",
        2,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
        ],
        left_aggregate_mv_schema_with_outputs(
            &schema,
            &keys,
            "__ivm_agg",
            &DataType::Int64,
            &[("m".to_string(), DataType::Int64)],
        )
        .unwrap(),
        vec!["k".to_string()],
        "SELECT s.k, (SELECT max(u.v) FROM __SRC1__ u WHERE u.k = s.k) * 2 + 1 \
         AS m FROM __SRC0__ s",
        "SELECT s.k, (SELECT max(u.v) FROM __SRC1__ u \
                      WHERE u.op <> 'delete' AND u.k = s.k) * 2 + 1 AS m \
         FROM __SRC0__ s WHERE s.op <> 'delete'",
        "SELECT k, m FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_having_subquery_matches_full_recompute() {
    // A single-statement HAVING scalar subquery: a global aggregate over the
    // lookup source (a cross join) or a per-key aggregate (a keyed join).
    // The reference is DataFusion's native evaluation of the same statement.
    let schema = source_schema();
    let mv_schema = multi_agg_mv_schema_for(
        &schema,
        &["g".to_string()],
        &[],
        &[("sum_v".to_string(), DataType::Int64)],
    )
    .unwrap();
    let seeds = [
        (0, 1, "g0", Some(10)),
        (0, 2, "g1", Some(30)),
        (0, 3, "g0", Some(20)),
        (1, 1, "g0", Some(15)),
        (1, 2, "g1", Some(25)),
        (1, 3, "g0", Some(40)),
    ];
    for (tag, definition_having, reference_having) in [
        (
            "havingglob",
            "SUM(v) > (SELECT MAX(v) FROM __SRC1__)",
            "SUM(v) > (SELECT MAX(v) FROM __SRC1__ WHERE op <> 'delete')",
        ),
        (
            "havingcorr",
            "SUM(v) > (SELECT MAX(d.v) FROM __SRC1__ d WHERE d.g = __SRC__.g)",
            "SUM(v) > (SELECT MAX(d.v) FROM __SRC1__ d \
                       WHERE d.op <> 'delete' AND d.g = __SRC__.g)",
        ),
        (
            "havingglobmulti",
            "SUM(v) > (SELECT MAX(v) + MIN(v) FROM __SRC1__)",
            "SUM(v) > (SELECT MAX(v) + MIN(v) FROM __SRC1__ \
                       WHERE op <> 'delete')",
        ),
        (
            "havingcorrmulti",
            "SUM(v) > (SELECT MAX(d.v) + MIN(d.v) FROM __SRC1__ d \
                       WHERE d.g = __SRC__.g)",
            "SUM(v) > (SELECT MAX(d.v) + MIN(d.v) FROM __SRC1__ d \
                       WHERE d.op <> 'delete' AND d.g = __SRC__.g)",
        ),
    ] {
        let definition = format!(
            "SELECT g, SUM(v) AS sum_v FROM __SRC__ GROUP BY g HAVING {definition_having}"
        );
        let reference = format!(
            "SELECT g, SUM(v) AS sum_v FROM __SRC__ WHERE op <> 'delete' \
             GROUP BY g HAVING {reference_having}"
        );
        run_oracle_seeded(
            tag,
            2,
            schema.clone(),
            false,
            &seeds,
            mv_schema.clone(),
            vec!["g".to_string()],
            &definition,
            &reference,
            "SELECT g, sum_v FROM __MV__",
        )
        .await;
    }
}

#[test_log::test(tokio::test)]
async fn oracle_lookup_chain_null_safe_matches_full_recompute() {
    // A null-safe left-deep lookup chain on a nullable key: a NULL key matches
    // NULL rows, and the 1:N steps keep the matched identities.
    let schema = nullable_source_schema();
    let steps = vec![
        LookupChainStep {
            source: 1,
            left: true,
            keys: vec!["v".to_string()],
            right_keys: vec!["v".to_string()],
            key_sources: Vec::new(),
            unique: false,
            key_exprs: JoinKeyExprs::default(),
        },
        LookupChainStep {
            source: 2,
            left: true,
            keys: vec!["v".to_string()],
            right_keys: vec!["v".to_string()],
            key_sources: Vec::new(),
            unique: false,
            key_exprs: JoinKeyExprs::default(),
        },
    ];
    let columns = vec![
        LookupChainColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        LookupChainColumn {
            source: 0,
            column: "v".to_string(),
            name: "v".to_string(),
        },
        LookupChainColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        LookupChainColumn {
            source: 2,
            column: "v".to_string(),
            name: "cv".to_string(),
        },
    ];
    run_oracle_seeded(
        "lookupchainnullsafe",
        3,
        schema.clone(),
        true,
        &[
            (0, 0, "g0", None),
            (0, 1, "g1", Some(10)),
            (1, 0, "g0", None),
            (1, 2, "g2", Some(10)),
            (2, 1, "g0", None),
        ],
        lookup_chain_mv_schema_for(
            &[schema.clone(), schema.clone(), schema.clone()],
            &steps,
            &columns,
        )
        .unwrap(),
        vec![
            "k".to_string(),
            lookup_chain_step_id_column(1),
            lookup_chain_step_id_column(2),
        ],
        "SELECT a.k, a.v, b.v AS bv, c.v AS cv FROM __SRC__ a \
         LEFT JOIN __SRC1__ b ON a.v IS NOT DISTINCT FROM b.v \
         LEFT JOIN __SRC2__ c ON a.v IS NOT DISTINCT FROM c.v",
        "SELECT a.k, a.v, b.v AS bv, c.v AS cv FROM __SRC__ a \
         LEFT JOIN __SRC1__ b ON (a.v IS NOT DISTINCT FROM b.v) \
          AND b.op <> 'delete' \
         LEFT JOIN __SRC2__ c ON (a.v IS NOT DISTINCT FROM c.v) \
          AND c.op <> 'delete' \
         WHERE a.op <> 'delete'",
        "SELECT k, v, bv, cv FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_lookup_chain_matches_full_recompute() {
    // A base table with two keyed 1:1 lookups; a missing key pads with NULL.
    let schema = source_schema();
    let steps = vec![
        LookupChainStep {
            source: 1,
            left: true,
            keys: vec!["k".to_string()],
            right_keys: vec!["k".to_string()],
            key_sources: Vec::new(),
            unique: true,
            key_exprs: JoinKeyExprs::default(),
        },
        LookupChainStep {
            source: 2,
            left: true,
            keys: vec!["k".to_string()],
            right_keys: vec!["k".to_string()],
            key_sources: Vec::new(),
            unique: true,
            key_exprs: JoinKeyExprs::default(),
        },
    ];
    let columns = vec![
        LookupChainColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        LookupChainColumn {
            source: 0,
            column: "v".to_string(),
            name: "v".to_string(),
        },
        LookupChainColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        LookupChainColumn {
            source: 2,
            column: "v".to_string(),
            name: "cv".to_string(),
        },
    ];
    let mv_schema = lookup_chain_mv_schema_for(
        &[schema.clone(), schema.clone(), schema.clone()],
        &steps,
        &columns,
    )
    .unwrap();
    run_oracle_seeded(
        "lookupchain",
        3,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
            (2, 1, "g0", Some(7)),
        ],
        mv_schema,
        vec!["k".to_string()],
        "SELECT a.k, a.v, b.v AS bv, c.v AS cv FROM __SRC0__ a \
         LEFT JOIN __SRC1__ b ON b.k = a.k \
         LEFT JOIN __SRC2__ c ON c.k = b.k",
        "SELECT a.k, a.v, b.v, c.v FROM \
             (SELECT k, v FROM __SRC0__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT k, v FROM __SRC1__ WHERE op <> 'delete') b ON b.k = a.k \
         LEFT JOIN (SELECT k, v FROM __SRC2__ WHERE op <> 'delete') c ON c.k = b.k",
        "SELECT k, v, bv, cv FROM __MV__",
    )
    .await;
}

#[test_log::test(tokio::test)]
async fn oracle_lookup_chain_1n_matches_full_recompute() {
    // A base table with a 1:N lookup on `g` and a 1:1 lookup on the matched
    // row's key; the MV merge key carries the 1:N identity column.
    let schema = source_schema();
    let steps = vec![
        LookupChainStep {
            source: 1,
            left: true,
            keys: vec!["g".to_string()],
            right_keys: vec!["g".to_string()],
            key_sources: Vec::new(),
            unique: false,
            key_exprs: JoinKeyExprs::default(),
        },
        LookupChainStep {
            source: 2,
            left: true,
            keys: vec!["k".to_string()],
            right_keys: vec!["k".to_string()],
            key_sources: vec![1],
            unique: true,
            key_exprs: JoinKeyExprs::default(),
        },
    ];
    let columns = vec![
        LookupChainColumn {
            source: 0,
            column: "k".to_string(),
            name: "k".to_string(),
        },
        LookupChainColumn {
            source: 0,
            column: "v".to_string(),
            name: "v".to_string(),
        },
        LookupChainColumn {
            source: 1,
            column: "v".to_string(),
            name: "bv".to_string(),
        },
        LookupChainColumn {
            source: 2,
            column: "v".to_string(),
            name: "cv".to_string(),
        },
    ];
    let mv_schema = lookup_chain_mv_schema_for(
        &[schema.clone(), schema.clone(), schema.clone()],
        &steps,
        &columns,
    )
    .unwrap();
    run_oracle_seeded(
        "lookupchain1n",
        3,
        schema.clone(),
        false,
        &[
            (0, 1, "g0", Some(10)),
            (0, 2, "g0", Some(30)),
            (1, 1, "g0", Some(5)),
            (1, 2, "g0", Some(50)),
            (2, 1, "g0", Some(7)),
        ],
        mv_schema,
        vec!["k".to_string(), lookup_chain_step_id_column(1)],
        "SELECT a.k, a.v, b.v AS bv, c.v AS cv FROM __SRC0__ a \
         LEFT JOIN __SRC1__ b ON b.g = a.g \
         LEFT JOIN __SRC2__ c ON c.k = b.k",
        "SELECT a.k, a.v, b.v, c.v FROM \
             (SELECT k, g, v FROM __SRC0__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT k, g, v FROM __SRC1__ WHERE op <> 'delete') b ON b.g = a.g \
         LEFT JOIN (SELECT k, v FROM __SRC2__ WHERE op <> 'delete') c ON c.k = b.k",
        "SELECT k, v, bv, cv FROM __MV__",
    )
    .await;
}

/// The Tier-2 fallback's differential oracle: the same statement that the
/// incremental analyzer rejects is recomputed in full on every round, so its
/// rows must keep matching the reference recompute (including updates and
/// deletes).
#[test_log::test(tokio::test)]
async fn oracle_fallback_matches_full_recompute() {
    // A mixed statement with a DISTINCT aggregate is not maintained
    // incrementally, and the result is deterministic, so the recompute can be
    // compared row by row.  (A `LIMIT` without `ORDER BY` is a fallback too,
    // but two plans may legitimately pick different rows.)
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("count_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    run_oracle(
        "fallback",
        1,
        mv_schema,
        vec!["g".to_string()],
        "SELECT g, SUM(v) AS sum_v, COUNT(DISTINCT v) AS count_v \
         FROM __SRC__ GROUP BY g",
        "SELECT g, SUM(v) AS sum_v, COUNT(DISTINCT v) AS count_v \
         FROM __SRC__ WHERE op <> 'delete' GROUP BY g",
        "SELECT g, sum_v, count_v FROM __MV__",
    )
    .await;
}

/// A bushy tree: the right side of an outer join is an inner join (a derived
/// step) and the inner payload is renamed, so every mutation round checks the
/// step's widened columns against the reference recompute.
#[test_log::test(tokio::test)]
async fn oracle_bushy_left_over_inner_matches_full_recompute() {
    let schema = source_schema();
    // The step keeps one payload per side (`b.g AS rv`, `c.k`) and widens to
    // the select names (the join key is `v` on both sides, so both payloads
    // are non-key columns).
    let step_schema = lakesoul_ivm::wide_keyed_join_view_schema_with_keys(
        &schema,
        &schema,
        &["k".to_string()],
        &["k".to_string()],
        &["v".to_string()],
        &lakesoul_ivm::JoinKeyExprs::default(),
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "g".to_string(),
                name: "rv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "k".to_string(),
                name: "k".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = lakesoul_ivm::keyed_join_output_primary_keys(
        &["k".to_string()],
        &["k".to_string()],
    );
    let mv_schema = lakesoul_ivm::left_join_view_schema_for(
        &schema,
        &step_schema,
        &["k".to_string()],
        &step_keys,
        &["k".to_string()],
        "v",
        "rv",
    )
    .unwrap();
    let seed = vec![
        (0usize, 0i64, "g0", Some(10i64)),
        (0, 1, "g1", Some(20)),
        (1, 0, "g0", Some(11)),
        (1, 1, "g1", Some(21)),
        (2, 0, "g0", Some(10)),
        (2, 1, "g1", Some(21)),
    ];
    run_oracle_seeded(
        "bushy",
        3,
        schema,
        false,
        &seed,
        mv_schema,
        lakesoul_ivm::keyed_join_output_primary_keys(&["k".to_string()], &step_keys),
        "SELECT a.v, x.rv FROM __SRC0__ a LEFT JOIN \
         (SELECT b.g AS rv, c.k FROM __SRC1__ b JOIN __SRC2__ c ON c.v = b.v) x \
         ON x.k = a.k",
        "SELECT a.v, x.rv FROM (SELECT k, v FROM __SRC0__ WHERE op <> 'delete') a \
         LEFT JOIN (SELECT b.g AS rv, c.k FROM \
                    (SELECT v, g FROM __SRC1__ WHERE op <> 'delete') b \
                    JOIN (SELECT v, k FROM __SRC2__ WHERE op <> 'delete') c \
                    ON c.v = b.v) x ON x.k = a.k",
        "SELECT left_value, right_value FROM __MV__",
    )
    .await;
}
