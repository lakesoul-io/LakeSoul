// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Print the IVM coverage matrix for the TPC-H-derived workload.
//!
//! For every `qNN.sql` in the checked-in TPC-H workload this example plans the
//! statement, optimizes it, and asks the incremental analyzer whether the
//! shape is maintainable.  It reports three variants:
//!
//! * `as-written`: the file exactly as checked in.
//! * `mv-definition`: the top-level `ORDER BY` / `LIMIT` removed.  A
//!   materialized view stores the unordered result; the final ordering and
//!   row limit are applied when the view is read.
//! * `ivm-definition`: the checked-in IVM variant under
//!   `benchmarks/tpch/queries/`, which also casts computed money expressions
//!   to `DECIMAL(18,2)` so the decimal-accumulator guard accepts them.
//!
//! Run from the repository root:
//!
//! ```text
//! cargo run -p lakesoul-ivm --example ivm_tpch_coverage
//! ```
//!
//! Set `TPCH_PROBE` to a single SQL statement to analyze that statement
//! instead of the matrix.
//!
//! The matrix is a prediction check, not a benchmark: it does not load data
//! or refresh a view.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::memory::MemTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    AnalyzeRequest, AnalyzedView, IvmTable, PhysicalFormat, ViewSpec, analyze_select,
};

/// The eight TPC-H tables and their LakeSoul primary keys.
const TABLES: &[(&str, &[&str])] = &[
    ("nation", &["n_nationkey"]),
    ("region", &["r_regionkey"]),
    ("supplier", &["s_suppkey"]),
    ("customer", &["c_custkey"]),
    ("part", &["p_partkey"]),
    ("partsupp", &["ps_partkey", "ps_suppkey"]),
    ("orders", &["o_orderkey"]),
    ("lineitem", &["l_orderkey", "l_linenumber"]),
];

fn schema(name: &str) -> SchemaRef {
    let fields = match name {
        "nation" => vec![
            field("n_nationkey", DataType::Int64),
            field("n_name", DataType::Utf8View),
            field("n_regionkey", DataType::Int64),
            field("n_comment", DataType::Utf8View),
        ],
        "region" => vec![
            field("r_regionkey", DataType::Int64),
            field("r_name", DataType::Utf8View),
            field("r_comment", DataType::Utf8View),
        ],
        "supplier" => vec![
            field("s_suppkey", DataType::Int64),
            field("s_name", DataType::Utf8View),
            field("s_address", DataType::Utf8View),
            field("s_nationkey", DataType::Int64),
            field("s_phone", DataType::Utf8View),
            field("s_acctbal", DataType::Decimal128(15, 2)),
            field("s_comment", DataType::Utf8View),
        ],
        "customer" => vec![
            field("c_custkey", DataType::Int64),
            field("c_name", DataType::Utf8View),
            field("c_address", DataType::Utf8View),
            field("c_nationkey", DataType::Int64),
            field("c_phone", DataType::Utf8View),
            field("c_acctbal", DataType::Decimal128(15, 2)),
            field("c_mktsegment", DataType::Utf8View),
            field("c_comment", DataType::Utf8View),
        ],
        "part" => vec![
            field("p_partkey", DataType::Int64),
            field("p_name", DataType::Utf8View),
            field("p_mfgr", DataType::Utf8View),
            field("p_brand", DataType::Utf8View),
            field("p_type", DataType::Utf8View),
            field("p_size", DataType::Int32),
            field("p_container", DataType::Utf8View),
            field("p_retailprice", DataType::Decimal128(15, 2)),
            field("p_comment", DataType::Utf8View),
        ],
        "partsupp" => vec![
            field("ps_partkey", DataType::Int64),
            field("ps_suppkey", DataType::Int64),
            field("ps_availqty", DataType::Int32),
            field("ps_supplycost", DataType::Decimal128(15, 2)),
            field("ps_comment", DataType::Utf8View),
        ],
        "orders" => vec![
            field("o_orderkey", DataType::Int64),
            field("o_custkey", DataType::Int64),
            field("o_orderstatus", DataType::Utf8View),
            field("o_totalprice", DataType::Decimal128(15, 2)),
            field("o_orderdate", DataType::Date32),
            field("o_orderpriority", DataType::Utf8View),
            field("o_clerk", DataType::Utf8View),
            field("o_shippriority", DataType::Int32),
            field("o_comment", DataType::Utf8View),
        ],
        "lineitem" => vec![
            field("l_orderkey", DataType::Int64),
            field("l_partkey", DataType::Int64),
            field("l_suppkey", DataType::Int64),
            field("l_linenumber", DataType::Int32),
            field("l_quantity", DataType::Decimal128(15, 2)),
            field("l_extendedprice", DataType::Decimal128(15, 2)),
            field("l_discount", DataType::Decimal128(15, 2)),
            field("l_tax", DataType::Decimal128(15, 2)),
            field("l_returnflag", DataType::Utf8View),
            field("l_linestatus", DataType::Utf8View),
            field("l_shipdate", DataType::Date32),
            field("l_commitdate", DataType::Date32),
            field("l_receiptdate", DataType::Date32),
            field("l_shipinstruct", DataType::Utf8View),
            field("l_shipmode", DataType::Utf8View),
            field("l_comment", DataType::Utf8View),
        ],
        other => panic!("unknown TPC-H table {other}"),
    };
    Arc::new(Schema::new(fields))
}

fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, false)
}

fn ivm_table(name: &str, primary_keys: &[&str]) -> IvmTable {
    IvmTable {
        table_id: format!("tpch_{name}"),
        table_name: name.to_string(),
        namespace: "tpch".to_string(),
        domain: "public".to_string(),
        creator: "coverage".to_string(),
        table_path: format!("file:///tmp/ivm-tpch-coverage/{name}"),
        schema: schema(name),
        primary_keys: primary_keys.iter().map(|key| key.to_string()).collect(),
        range_partition_columns: Vec::new(),
        internal_columns: Vec::new(),
        bucket_columns: Vec::new(),
        hash_bucket_num: "1".to_string(),
        cdc_column: None,
        file_format: PhysicalFormat::Parquet,
        allow_fallback: false,
    }
}

/// Remove the top-level `ORDER BY` / `LIMIT` from a planned statement.
///
/// A materialized view stores the unordered result; the final ordering and
/// row limit belong to the read.  The planner puts a `Limit` above a `Sort`
/// for `ORDER BY ... LIMIT`, and a `Sort` at the root for a bare `ORDER BY`.
fn strip_top_sort_limit(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Limit(limit) => {
            strip_top_sort_limit(Arc::unwrap_or_clone(limit.input))
        }
        LogicalPlan::Sort(sort) => strip_top_sort_limit(Arc::unwrap_or_clone(sort.input)),
        other => other,
    }
}

fn request(query: &str) -> AnalyzeRequest {
    AnalyzeRequest {
        view_id: format!("tpch_{query}_mv"),
        mv_table_id: format!("tpch_{query}_mv"),
        state_table_id: Some(format!("tpch_{query}_state")),
        derived: false,
        external_sources: HashMap::new(),
        referenced_columns: None,
    }
}

fn classify(analyzed: &Result<AnalyzedView, String>) -> &'static str {
    match analyzed {
        Ok(view) if matches!(view.spec, ViewSpec::Fallback { .. }) => "fallback",
        Ok(_) => "incremental",
        Err(error)
            if error.contains("materialized as a derived view")
                || error.contains("a derived source") =>
        {
            "derived"
        }
        Err(_) => "unsupported",
    }
}

fn one_line(error: &str) -> String {
    let error = error.replace('\n', " ");
    let error = error.trim();
    if error.len() <= 160 {
        return error.to_string();
    }
    let mut end = 160;
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &error[..end])
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workload = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../postgres-lakesoul/benchmark/workloads/tpch/queries");
    let ivm_workload =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("benchmarks/tpch/queries");
    let ctx = SessionContext::new();
    let mut tables = HashMap::new();
    for (name, primary_keys) in TABLES {
        let table = ivm_table(name, primary_keys);
        let memory = MemTable::try_new(table.schema.clone(), vec![vec![]])?;
        ctx.register_table(*name, Arc::new(memory))?;
        tables.insert((*name).to_string(), table);
    }

    println!("| Query | as-written | mv-definition | ivm-definition | Detail |");
    println!("|---|---|---|---|---|");
    if let Ok(sql) = std::env::var("TPCH_PROBE") {
        let result = analyze(&ctx, &sql, &tables, "probe", true).await;
        println!("probe: {result:?}");
        return Ok(());
    }
    for number in 1..=22 {
        let query = format!("q{number:02}");
        let path = workload.join(format!("{query}.sql"));
        let sql = std::fs::read_to_string(&path).map_err(|error| {
            std::io::Error::other(format!("read {}: {error}", path.display()))
        })?;
        let sql = sql.replace("{{SF}}", "1.0");

        let written = analyze(&ctx, &sql, &tables, &query, false).await;
        let view = analyze(&ctx, &sql, &tables, &query, true).await;

        let ivm_path = ivm_workload.join(format!("{query}.sql"));
        let ivm = match std::fs::read_to_string(&ivm_path) {
            Ok(sql) => Some(
                analyze(&ctx, &sql.replace("{{SF}}", "1.0"), &tables, &query, false)
                    .await,
            ),
            Err(_) => None,
        };

        let detail = match &ivm {
            Some(analyzed) => match analyzed {
                Ok(view) => match &view.spec {
                    ViewSpec::Fallback { reason, .. } => one_line(reason),
                    _ => String::new(),
                },
                Err(error) => one_line(error),
            },
            None => match &view {
                Ok(analyzed) => match &analyzed.spec {
                    ViewSpec::Fallback { reason, .. } => one_line(reason),
                    _ => String::new(),
                },
                Err(error) => one_line(error),
            },
        };
        println!(
            "| {query} | {} | {} | {} | {detail} |",
            classify(&written),
            classify(&view),
            ivm.as_ref().map_or("-", classify)
        );
    }
    Ok(())
}

async fn analyze(
    ctx: &SessionContext,
    sql: &str,
    tables: &HashMap<String, IvmTable>,
    query: &str,
    strip: bool,
) -> Result<AnalyzedView, String> {
    let plan = ctx
        .state()
        .create_logical_plan(sql)
        .await
        .map_err(|error| format!("plan {query}: {error}"))?;
    let plan = if strip {
        strip_top_sort_limit(plan)
    } else {
        plan
    };
    let plan = ctx
        .state()
        .optimize(&plan)
        .map_err(|error| format!("optimize {query}: {error}"))?;
    analyze_select(&plan, tables, &request(query)).map_err(|error| error.to_string())
}
