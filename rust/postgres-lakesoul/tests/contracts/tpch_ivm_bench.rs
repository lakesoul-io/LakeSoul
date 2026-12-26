// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Manual TPC-H IVM refresh benchmark.
//!
//! This is intentionally `#[ignore]`d: it materializes the TPC-H fixture,
//! creates two targets per query, bootstraps the incremental target once,
//! times two incremental refreshes and one full recompute at the final source
//! state.  Run it in the release profile for timings:
//!
//! ```text
//! LAKESOUL_TPCH_SCALE=0.1 cargo test --release -p postgres-lakesoul \
//!     --test contracts tpch_ivm_refresh_benchmark -- --ignored --nocapture
//! ```
//!
//! The incremental target runs through `lakesoul.ivm.enabled = on`; the full
//! target is a plain table refreshed with `DELETE` + `INSERT ... SELECT` while
//! IVM is off.  Both targets receive the same statement and the same source
//! delta, so the speedup measures the maintenance strategy rather than a
//! different query.  The harness rejects any Tier-2 fallback view, checks the
//! targets after bootstrap and final recompute, and runs an untimed replay
//! that verifies the incremental target after every round (bidirectional
//! `EXCEPT ALL` for exact queries, displayed-value tolerance for Q08/Q14/Q17).

use crate::support;
use crate::support::tpch::TpchConfig;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};
use datafusion::arrow::array::UInt64Array;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use tokio_postgres::Client;

/// The source delta one query's refresh is measured against.
///
/// A delta has to change the query's result, or the incremental refresh is a
/// no-op and the comparison measures empty-refresh overhead instead of
/// maintenance.  Each variant inserts rows that pass one query family's
/// filters; the full target gets the same statement.
#[derive(Clone, Copy)]
enum Delta {
    /// New `lineitem` rows on orders before 1995-03-15, shipped after it.
    LineitemAfterMarch1995,
    /// New `lineitem` rows shipped in 1994 (Q1, Q6 filters).
    Lineitem1994,
    /// New `lineitem` rows on 1994 orders in the ASIA region, with a supplier
    /// from the customer's nation (Q5 filters).
    LineitemAsia1994,
    /// New `lineitem` rows on 1993 Q4 orders, returnflag `R` (Q10 filters).
    LineitemReturning1993,
    /// New orders in the 1993 Q3 window, each with a line item whose commit
    /// date precedes its receipt date (Q4 `EXISTS`).
    OrdersWithDelayedLineitem,
    /// New `lineitem` rows on a `Brand#12`/`SM CASE` part (Q19).
    LineitemBrand12,
    /// New `lineitem` rows shipped 1995 between FRANCE and GERMANY
    /// customer/supplier nations (Q7).
    LineitemFranceGermany,
    /// New `lineitem` rows on a `%green%` part through its partsupp (Q9).
    LineitemGreenPart,
    /// New `lineitem` rows in `MAIL` mode with ship < commit < receipt in
    /// February 1994 (Q12).
    LineitemMail1994,
    /// New `lineitem` rows on a `PROMO%` part shipped September 1995 (Q14).
    LineitemPromoSept1995,
    /// New parts with complaint-free suppliers in a fresh brand/type/size
    /// group (Q16).
    PartSuppBenchGroup,
    /// A new minimum-cost Europe supply row for one brass part (Q2).
    PartsuppMinCost,
    /// New lineitems on 1995 Brazil-customer orders for an economy steel
    /// part from a Brazil supplier (Q8 numerator and denominator).
    LineitemBrazil1995,
    /// A boosted Germany supply row for one part (Q11 threshold group).
    PartsuppEuropeBoost,
    /// New orders for the first customer (Q13 count distribution).
    OrdersForFirstCustomer,
    /// New 1996-Q1 lineitems concentrated on one supplier (Q15 maximum).
    Lineitem1996Supplier,
    /// New cheap lineitems on a Brand#23/MED BOX part (Q17).
    LineitemCheapForestPart,
    /// Enough quantity on one low order to cross the 300 threshold (Q18).
    LineitemThresholdOrder,
    /// A stocked forest part from a Canada supplier (Q20).
    PartsuppForestCanada,
    /// Orders with a waiting line, a foreign-supplier line, and no other
    /// waiting line (Q21).
    OrdersWithWaitingLines,
    /// A high-balance customer in country-code 13 (Q22).
    CustomerHighBalance,
}

/// The user-visible columns and DDL of one benchmark query.
struct BenchQuery {
    name: &'static str,
    select: &'static str,
    columns: &'static str,
    ddl: &'static str,
    primary_key: &'static str,
    delta: Delta,
}

const Q01: BenchQuery = BenchQuery {
    name: "q01",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q01.sql"),
    columns: "l_returnflag, l_linestatus, sum_qty, sum_base_price, \
              sum_disc_price, sum_charge, avg_qty, avg_price, avg_disc, \
              count_order",
    ddl: "l_returnflag TEXT NOT NULL, l_linestatus TEXT NOT NULL, \
          sum_qty DECIMAL(25,2), sum_base_price DECIMAL(25,2), \
          sum_disc_price DECIMAL(28,2), sum_charge DECIMAL(28,2), \
          avg_qty DECIMAL(19,6), avg_price DECIMAL(19,6), \
          avg_disc DECIMAL(19,6), count_order BIGINT NOT NULL",
    primary_key: "l_returnflag, l_linestatus",
    delta: Delta::Lineitem1994,
};

// The first join query: it exercises the decimal cast and the derived join.
const Q03: BenchQuery = BenchQuery {
    name: "q03",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q03.sql"),
    columns: "l_orderkey, revenue, o_orderdate, o_shippriority",
    ddl: "l_orderkey BIGINT NOT NULL, revenue DECIMAL(28,2), \
          o_orderdate DATE NOT NULL, o_shippriority INTEGER NOT NULL",
    primary_key: "l_orderkey",
    delta: Delta::LineitemAfterMarch1995,
};

const Q06: BenchQuery = BenchQuery {
    name: "q06",
    select: "SELECT 1 AS id, \
             sum(CAST(l_extendedprice * l_discount AS DECIMAL(18,2))) AS revenue \
             FROM lineitem \
             WHERE l_shipdate >= CAST('1994-01-01' AS date) \
               AND l_shipdate < CAST('1995-01-01' AS date) \
               AND l_discount BETWEEN 0.05 AND 0.07 \
               AND l_quantity < 24",
    columns: "id, revenue",
    ddl: "id BIGINT NOT NULL, revenue DECIMAL(28,2)",
    primary_key: "id",
    delta: Delta::Lineitem1994,
};

const Q05: BenchQuery = BenchQuery {
    name: "q05",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q05.sql"),
    columns: "n_name, revenue",
    ddl: "n_name TEXT NOT NULL, revenue DECIMAL(28,2)",
    primary_key: "n_name",
    delta: Delta::LineitemAsia1994,
};

const Q10: BenchQuery = BenchQuery {
    name: "q10",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q10.sql"),
    columns: "c_custkey, c_name, revenue, c_acctbal, n_name, c_address, \
              c_phone, c_comment",
    ddl: "c_custkey BIGINT NOT NULL, c_name TEXT NOT NULL, \
          revenue DECIMAL(28,2), c_acctbal DECIMAL(15,2) NOT NULL, \
          n_name TEXT NOT NULL, c_address TEXT NOT NULL, \
          c_phone TEXT NOT NULL, c_comment TEXT NOT NULL",
    primary_key: "c_custkey",
    delta: Delta::LineitemReturning1993,
};

const Q04: BenchQuery = BenchQuery {
    name: "q04",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q04.sql"),
    columns: "o_orderpriority, order_count",
    ddl: "o_orderpriority TEXT NOT NULL, order_count BIGINT NOT NULL",
    primary_key: "o_orderpriority",
    delta: Delta::OrdersWithDelayedLineitem,
};

// A global aggregate has no key of its own; the constant id keeps the target
// keyed like Q06, so the refresh writes delete/insert rows merge-on-read can
// resolve.
const Q19: BenchQuery = BenchQuery {
    name: "q19",
    select: concat!(
        "SELECT 1 AS id, * FROM (",
        include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q19.sql"),
        ") q"
    ),
    columns: "id, revenue",
    ddl: "id BIGINT NOT NULL, revenue DECIMAL(28,2)",
    primary_key: "id",
    delta: Delta::LineitemBrand12,
};

const Q07: BenchQuery = BenchQuery {
    name: "q07",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q07.sql"),
    columns: "supp_nation, cust_nation, l_year, revenue",
    ddl: "supp_nation TEXT NOT NULL, cust_nation TEXT NOT NULL, \
          l_year INTEGER NOT NULL, revenue DECIMAL(28,2)",
    primary_key: "supp_nation, cust_nation, l_year",
    delta: Delta::LineitemFranceGermany,
};

const Q09: BenchQuery = BenchQuery {
    name: "q09",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q09.sql"),
    columns: "nation, o_year, sum_profit",
    ddl: "nation TEXT NOT NULL, o_year INTEGER NOT NULL, \
          sum_profit DECIMAL(28,2)",
    primary_key: "nation, o_year",
    delta: Delta::LineitemGreenPart,
};

const Q12: BenchQuery = BenchQuery {
    name: "q12",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q12.sql"),
    columns: "l_shipmode, high_line_count, low_line_count",
    ddl: "l_shipmode TEXT NOT NULL, high_line_count BIGINT NOT NULL, \
          low_line_count BIGINT NOT NULL",
    primary_key: "l_shipmode",
    delta: Delta::LineitemMail1994,
};

// The division makes the result a float; the constant id keys the target
// like Q06/Q19.
const Q14: BenchQuery = BenchQuery {
    name: "q14",
    select: concat!(
        "SELECT 1 AS id, * FROM (",
        include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q14.sql"),
        ") q"
    ),
    // The division is a Float64: the accumulator evaluates it over
    // DECIMAL(28,2) measures, the full scan over DECIMAL(38) sums, so the
    // last bits can differ (16.289894711091513 vs ...517 at SF0.1).  Compare
    // at 1e-10 instead of bit-exactly, like TPC-H's own tolerance.
    columns: "id, CAST(promo_revenue AS DECIMAL(28,10)) AS promo_revenue",
    ddl: "id BIGINT NOT NULL, promo_revenue DOUBLE PRECISION",
    primary_key: "id",
    delta: Delta::LineitemPromoSept1995,
};

const Q16: BenchQuery = BenchQuery {
    name: "q16",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q16.sql"),
    columns: "p_brand, p_type, p_size, supplier_cnt",
    ddl: "p_brand TEXT NOT NULL, p_type TEXT NOT NULL, \
          p_size INTEGER NOT NULL, supplier_cnt BIGINT NOT NULL",
    primary_key: "p_brand, p_type, p_size",
    delta: Delta::PartSuppBenchGroup,
};

const Q02: BenchQuery = BenchQuery {
    name: "q02",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q02.sql"),
    columns: "s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, \
              s_comment",
    ddl: "s_acctbal DECIMAL(15,2) NOT NULL, s_name TEXT NOT NULL, \
          n_name TEXT NOT NULL, p_partkey BIGINT NOT NULL, p_mfgr TEXT NOT NULL, \
          s_address TEXT NOT NULL, s_phone TEXT NOT NULL, s_comment TEXT NOT NULL",
    primary_key: "p_partkey, s_name",
    delta: Delta::PartsuppMinCost,
};

const Q08: BenchQuery = BenchQuery {
    name: "q08",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q08.sql"),
    // The division rounds differently over the accumulator measures than
    // over the full scan's sums (0.028649 vs 0.028648 at SF0.1, and a
    // boundary straddle after delta rounds); compare at 1e-4, like Q14's
    // tolerance.
    columns: "o_year, CAST(ROUND(mkt_share, 4) AS DECIMAL(28,10)) AS mkt_share",
    ddl: "o_year INTEGER NOT NULL, mkt_share DECIMAL(38,6)",
    primary_key: "o_year",
    delta: Delta::LineitemBrazil1995,
};

const Q11: BenchQuery = BenchQuery {
    name: "q11",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q11.sql"),
    columns: "p_partkey, value",
    ddl: "p_partkey BIGINT NOT NULL, value DECIMAL(36,2)",
    primary_key: "p_partkey",
    delta: Delta::PartsuppEuropeBoost,
};

const Q13: BenchQuery = BenchQuery {
    name: "q13",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q13.sql"),
    columns: "c_count, custdist",
    ddl: "c_count BIGINT NOT NULL, custdist BIGINT NOT NULL",
    primary_key: "c_count",
    delta: Delta::OrdersForFirstCustomer,
};

const Q15: BenchQuery = BenchQuery {
    name: "q15",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q15.sql"),
    columns: "s_suppkey, s_name, s_address, s_phone, total_revenue",
    ddl: "s_suppkey BIGINT NOT NULL, s_name TEXT NOT NULL, \
          s_address TEXT NOT NULL, s_phone TEXT NOT NULL, \
          total_revenue DECIMAL(28,2)",
    primary_key: "s_suppkey",
    delta: Delta::Lineitem1996Supplier,
};

// The division is a Float64, compared at 1e-10 like Q14.
const Q17: BenchQuery = BenchQuery {
    name: "q17",
    select: concat!(
        "SELECT 1 AS id, * FROM (",
        include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q17.sql"),
        ") q"
    ),
    // The division is Float64 over a Float64 aggregate: the incremental
    // sum divides the same rows but with different summation metadata, so
    // the last bits can differ; compare at 1e-4 like Q08/Q14.
    columns: "id, CAST(ROUND(avg_yearly, 4) AS DECIMAL(28,10)) AS avg_yearly",
    ddl: "id BIGINT NOT NULL, avg_yearly DOUBLE PRECISION",
    primary_key: "id",
    delta: Delta::LineitemCheapForestPart,
};

const Q18: BenchQuery = BenchQuery {
    name: "q18",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q18.sql"),
    columns: "c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, quantity",
    ddl: "c_name TEXT NOT NULL, c_custkey BIGINT NOT NULL, \
          o_orderkey BIGINT NOT NULL, o_orderdate DATE NOT NULL, \
          o_totalprice DECIMAL(15,2) NOT NULL, quantity DECIMAL(25,2)",
    primary_key: "o_orderkey",
    delta: Delta::LineitemThresholdOrder,
};

const Q20: BenchQuery = BenchQuery {
    name: "q20",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q20.sql"),
    columns: "s_name, s_address",
    ddl: "s_name TEXT NOT NULL, s_address TEXT NOT NULL",
    primary_key: "s_name",
    delta: Delta::PartsuppForestCanada,
};

const Q21: BenchQuery = BenchQuery {
    name: "q21",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q21.sql"),
    columns: "s_name, numwait",
    ddl: "s_name TEXT NOT NULL, numwait BIGINT NOT NULL",
    primary_key: "s_name",
    delta: Delta::OrdersWithWaitingLines,
};

const Q22: BenchQuery = BenchQuery {
    name: "q22",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q22.sql"),
    columns: "cntrycode, numcust, totacctbal",
    ddl: "cntrycode TEXT NOT NULL, numcust BIGINT NOT NULL, \
          totacctbal DECIMAL(25,2)",
    primary_key: "cntrycode",
    delta: Delta::CustomerHighBalance,
};

const QUERIES: [&BenchQuery; 22] = [
    &Q02, &Q01, &Q06, &Q03, &Q04, &Q05, &Q10, &Q19, &Q07, &Q09, &Q12, &Q14, &Q16, &Q08,
    &Q11, &Q13, &Q15, &Q17, &Q18, &Q20, &Q21, &Q22,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM benchmark; materializes the TPC-H fixture"]
async fn tpch_ivm_refresh_benchmark() -> Result<()> {
    let config = TpchConfig::from_env()?;
    support::run_tpch_suite(config.clone(), |h| {
        Box::pin(async move {
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
            // The harness caps statements at 60 s.  A SF10 keyed refresh can
            // build the per-file lookup indexes on its first window and take
            // longer than that; the benchmark measures the statement, so keep
            // it unbounded.
            h.lake.batch_execute("SET statement_timeout = 0").await?;
            let refreshes = env_usize("LAKESOUL_TPCH_IVM_REFRESHES", 2);
            let change_rows = env_usize("LAKESOUL_TPCH_IVM_CHANGE_ROWS", 1_000);
            eprintln!(
                "tpch-ivm: scale={} layout={} cache={} refreshes={} \
                 requested_change_rows={}",
                config.scale, config.layout, config.cache, refreshes, change_rows
            );
            let selected = std::env::var("LAKESOUL_TPCH_IVM_QUERIES")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>();
            for (index, query) in QUERIES.iter().enumerate() {
                if !selected.is_empty() && !selected.iter().any(|name| name == query.name)
                {
                    continue;
                }
                run_query(
                    h,
                    query,
                    refreshes,
                    change_rows,
                    100 * (index + 1),
                    config.scale,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn create_query_targets(
    client: &Client,
    query: &BenchQuery,
    inc: &str,
    full: &str,
) -> Result<()> {
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {inc}"))
        .await?;
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {full}"))
        .await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {inc} ({}, \"rowKinds\" TEXT NOT NULL, \
             __ivm_epoch BIGINT NOT NULL, PRIMARY KEY ({})) \
             WITH (hash_bucket_num = {}, use_cdc = true, \
                   lakesoul_cdc_change_column = 'rowKinds')",
            query.ddl,
            query.primary_key,
            support::tpch::TPCH_HASH_BUCKETS
        ))
        .await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {full} ({}, PRIMARY KEY ({})) \
             WITH (hash_bucket_num = {})",
            query.ddl,
            query.primary_key,
            support::tpch::TPCH_HASH_BUCKETS
        ))
        .await?;
    Ok(())
}

async fn run_query(
    harness: &support::Harness,
    query: &BenchQuery,
    refreshes: usize,
    change_rows: usize,
    linenumber_base: usize,
    scale: &str,
) -> Result<()> {
    let client = &harness.lake;
    let management = harness.management();
    let namespace = &harness.lake_namespace;
    // Workload files carry a {{SF}} scale placeholder (Q11's threshold).
    let select = query.select.replace("{{SF}}", scale);
    let query = &BenchQuery {
        select: Box::leak(select.into_boxed_str()),
        ..*query
    };
    let inc = format!("tpch_ivm_{}_inc", query.name);
    let full = format!("tpch_ivm_{}_full", query.name);
    create_query_targets(client, query, &inc, &full).await?;

    client
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    let started = Instant::now();
    client
        .execute(&format!("INSERT INTO {inc} {}", query.select), &[])
        .await?;
    let bootstrap = started.elapsed();
    client
        .batch_execute("SET lakesoul.ivm.enabled = off")
        .await?;
    client.batch_execute(&format!("DELETE FROM {full}")).await?;
    client
        .execute(&format!("INSERT INTO {full} {}", query.select), &[])
        .await?;
    client
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    verify(client, query, &inc, &full).await?;
    ensure_incremental(harness, query, &inc).await?;
    eprintln!("tpch-ivm {}: bootstrap={:.1}ms", query.name, ms(bootstrap));
    let mut incremental = Vec::with_capacity(refreshes);
    for round in 0..refreshes {
        // A delta that does not change the result only measures empty-refresh
        // overhead: the incremental target would pass `EXCEPT ALL` without
        // maintaining anything.  Snapshot the result and require a change.
        let before = target_rows(client, query, &inc).await?;
        let source_started = Instant::now();
        let writes = apply_delta(
            query,
            management,
            namespace,
            change_rows,
            linenumber_base + round,
            round,
        )
        .await?;
        let source_write = source_started.elapsed();
        let started = Instant::now();
        client
            .execute(&format!("INSERT INTO {inc} {}", query.select), &[])
            .await?;
        let incr = started.elapsed();
        ensure_incremental(harness, query, &inc).await?;
        let after = target_rows(client, query, &inc).await?;
        ensure!(
            before != after,
            "{}: the round's delta did not change the target; the query would \
             measure empty-refresh overhead",
            query.name
        );
        incremental.push(incr);
        eprintln!(
            "tpch-ivm {},round={},requested_change_rows={},observed_writes={},\
             source_write={:.1}ms,incr={:.1}ms",
            query.name,
            round,
            change_rows,
            format_writes(&writes),
            ms(source_write),
            ms(incr)
        );
    }
    // One full recompute over the state after all incremental deltas; the
    // final EXCEPT ALL check compares the two targets at the same source state.
    client
        .batch_execute("SET lakesoul.ivm.enabled = off")
        .await?;
    let started = Instant::now();
    client.batch_execute(&format!("DELETE FROM {full}")).await?;
    client
        .execute(&format!("INSERT INTO {full} {}", query.select), &[])
        .await?;
    let full_time = started.elapsed();
    client
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    verify(client, query, &inc, &full).await?;
    let incr_cold = incremental[0];
    let mut warm_samples = if incremental.len() > 1 {
        incremental[1..].to_vec()
    } else {
        incremental.clone()
    };
    let incr_warm = percentile(&mut warm_samples, 50);
    let incr_avg =
        incremental.iter().copied().sum::<Duration>() / incremental.len() as u32;
    eprintln!(
        "tpch-ivm {}: incr_cold={:.1}ms incr_warm={:.1}ms incr_avg={:.1}ms full={:.1}ms speedup={:.2}x verification={}",
        query.name,
        ms(incr_cold),
        ms(incr_warm),
        ms(incr_avg),
        ms(full_time),
        full_time.as_secs_f64() / incr_warm.as_secs_f64(),
        verification_mode(query)
    );
    // Untimed correctness replay on fresh targets after all timed numbers are
    // recorded.  Verifying after every replay refresh rejects a wrong cold
    // result later masked by a correct warm result, without warming the timed
    // run it is checking.
    harness.finish_tpch_query(query.name).await?;
    replay_query(
        harness,
        query,
        refreshes,
        change_rows,
        linenumber_base,
        scale,
    )
    .await?;
    harness.finish_tpch_query(query.name).await?;
    Ok(())
}

async fn replay_query(
    harness: &support::Harness,
    query: &BenchQuery,
    refreshes: usize,
    change_rows: usize,
    linenumber_base: usize,
    scale: &str,
) -> Result<()> {
    let client = &harness.lake;
    let management = harness.management();
    let namespace = &harness.lake_namespace;
    let select = query.select.replace("{{SF}}", scale);
    let query = &BenchQuery {
        select: Box::leak(select.into_boxed_str()),
        ..*query
    };
    let inc = format!("tpch_ivm_{}_inc", query.name);
    let full = format!("tpch_ivm_{}_full", query.name);
    create_query_targets(client, query, &inc, &full).await?;
    client
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    client
        .execute(&format!("INSERT INTO {inc} {}", query.select), &[])
        .await?;
    client
        .batch_execute("SET lakesoul.ivm.enabled = off")
        .await?;
    client.batch_execute(&format!("DELETE FROM {full}")).await?;
    client
        .execute(&format!("INSERT INTO {full} {}", query.select), &[])
        .await?;
    client
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    verify(client, query, &inc, &full).await?;
    ensure_incremental(harness, query, &inc).await?;
    for round in 0..refreshes {
        let writes = apply_delta(
            query,
            management,
            namespace,
            change_rows,
            linenumber_base + round,
            round,
        )
        .await?;
        client
            .execute(&format!("INSERT INTO {inc} {}", query.select), &[])
            .await?;
        ensure_incremental(harness, query, &inc).await?;
        client
            .batch_execute("SET lakesoul.ivm.enabled = off")
            .await?;
        client.batch_execute(&format!("DELETE FROM {full}")).await?;
        client
            .execute(&format!("INSERT INTO {full} {}", query.select), &[])
            .await?;
        client
            .batch_execute("SET lakesoul.ivm.enabled = on")
            .await?;
        verify(client, query, &inc, &full).await?;
        eprintln!(
            "tpch-ivm {} replay: round={} requested_change_rows={} observed_writes={} verified={}",
            query.name,
            round,
            change_rows,
            format_writes(&writes),
            verification_mode(query)
        );
    }
    Ok(())
}

fn delta_statements(
    query: &BenchQuery,
    lake: &str,
    rows: usize,
    round: usize,
    round_index: usize,
) -> Vec<String> {
    // Every delta row carries a fresh key (round-based line numbers and
    // partkeys), so INSERT OR REPLACE is exact here — and it matters: a
    // plain INSERT into a keyed table pays an `InsertOnly` uniqueness
    // check that scans every existing key (measured 2,479 ms vs 26 ms for
    // 1,000 rows at SF10, and ~150 s at SF100).  The delta write is not
    // what this benchmark measures.
    let dated = |from: &str,
                 partkey: &str,
                 orderkey: &str,
                 suppkey: &str,
                 ship: &str,
                 commit: &str,
                 receipt: &str| {
        format!(
            "INSERT OR REPLACE INTO {lake}.lineitem \
             SELECT {orderkey}, {partkey} AS l_partkey, \
                    {suppkey} AS l_suppkey, {round} AS l_linenumber, \
                    10.00 AS l_quantity, 1000.00 AS l_extendedprice, \
                    0.06 AS l_discount, 0.02 AS l_tax, 'R' AS l_returnflag, \
                    'F' AS l_linestatus, DATE '{ship}' AS l_shipdate, \
                    DATE '{commit}' AS l_commitdate, \
                    DATE '{receipt}' AS l_receiptdate, \
                    'DELIVER IN PERSON' AS l_shipinstruct, 'AIR' AS l_shipmode, \
                    'bench' AS l_comment \
             FROM ({from}) o"
        )
    };
    let lineitem = |from: &str, orderkey: &str, suppkey: &str, ship: &str| {
        dated(from, "1", orderkey, suppkey, ship, ship, ship)
    };
    match query.delta {
        Delta::LineitemAfterMarch1995 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey FROM {lake}.orders o \
                 JOIN {lake}.customer c ON c.c_custkey = o.o_custkey \
                 WHERE c.c_mktsegment = 'BUILDING' \
                   AND o.o_orderdate < DATE '1995-03-15' \
                 ORDER BY o.o_orderkey LIMIT {rows}"
            ),
            "o.o_orderkey",
            "1",
            "1995-06-01",
        )],
        Delta::Lineitem1994 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey FROM {lake}.orders o \
                 WHERE o.o_orderdate < DATE '1995-03-15' \
                 ORDER BY o.o_orderkey LIMIT {rows}"
            ),
            "o.o_orderkey",
            "1",
            "1994-03-01",
        )],
        Delta::LineitemAsia1994 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey, s.s_suppkey FROM (\
                   SELECT o.o_orderkey, c.c_nationkey FROM {lake}.orders o \
                   JOIN {lake}.customer c ON c.c_custkey = o.o_custkey \
                   JOIN {lake}.nation n ON n.n_nationkey = c.c_nationkey \
                   JOIN {lake}.region r ON r.r_regionkey = n.n_regionkey \
                   WHERE r.r_name = 'ASIA' \
                     AND o.o_orderdate >= DATE '1994-01-01' \
                     AND o.o_orderdate < DATE '1995-01-01' \
                   ORDER BY o.o_orderkey LIMIT {rows}\
                 ) o \
                 JOIN (\
                   SELECT s_nationkey, min(s_suppkey) AS s_suppkey \
                   FROM {lake}.supplier GROUP BY s_nationkey\
                 ) s ON s.s_nationkey = o.c_nationkey"
            ),
            "o.o_orderkey",
            "o.s_suppkey",
            "1994-03-01",
        )],
        Delta::LineitemReturning1993 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey FROM {lake}.orders o \
                 WHERE o.o_orderdate >= DATE '1993-10-01' \
                   AND o.o_orderdate < DATE '1994-01-01' \
                 ORDER BY o.o_orderkey LIMIT {rows}"
            ),
            "o.o_orderkey",
            "1",
            "1994-01-15",
        )],
        Delta::OrdersWithDelayedLineitem => vec![
            format!(
                "INSERT OR REPLACE INTO {lake}.orders \
                 SELECT 900000000 + {round} * 100000 \
                          + row_number() over (order by c_custkey), \
                        1, 'O', 1000.00, DATE '1993-08-01', '1-URGENT', \
                        'Clerk#000000001', 0, 'bench' \
                 FROM (SELECT c_custkey FROM {lake}.customer \
                       ORDER BY c_custkey LIMIT {rows}) c"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.lineitem \
                 SELECT 900000000 + {round} * 100000 \
                          + row_number() over (order by c_custkey) \
                          AS l_orderkey, \
                        1 AS l_partkey, 1 AS l_suppkey, 1 AS l_linenumber, \
                        10.00 AS l_quantity, 1000.00 AS l_extendedprice, \
                        0.06 AS l_discount, 0.02 AS l_tax, \
                        'R' AS l_returnflag, 'F' AS l_linestatus, \
                        DATE '1993-07-15' AS l_shipdate, \
                        DATE '1993-07-20' AS l_commitdate, \
                        DATE '1993-07-25' AS l_receiptdate, \
                        'DELIVER IN PERSON' AS l_shipinstruct, \
                        'AIR' AS l_shipmode, 'bench' AS l_comment \
                 FROM (SELECT c_custkey FROM {lake}.customer \
                       ORDER BY c_custkey LIMIT {rows}) c"
            ),
        ],
        Delta::LineitemBrand12 => vec![dated(
            &format!(
                "SELECT o.o_orderkey, p.p_partkey FROM (\
                   SELECT p_partkey FROM {lake}.part \
                   WHERE p_brand = 'Brand#12' \
                     AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') \
                     AND p_size BETWEEN 1 AND 5 \
                   ORDER BY p_partkey LIMIT 1\
                 ) p \
                 CROSS JOIN (\
                   SELECT o_orderkey FROM {lake}.orders \
                   ORDER BY o_orderkey LIMIT {rows}\
                 ) o"
            ),
            "o.p_partkey",
            "o.o_orderkey",
            "1",
            "1995-06-01",
            "1995-06-01",
            "1995-06-01",
        )],
        Delta::LineitemFranceGermany => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey, CASE WHEN cn.n_name = 'FRANCE' THEN g.s_suppkey ELSE f.s_suppkey END AS s_suppkey FROM (SELECT o_orderkey, o_custkey FROM {lake}.orders ORDER BY o_orderkey LIMIT 200000) o JOIN {lake}.customer c ON c.c_custkey = o.o_custkey JOIN {lake}.nation cn ON cn.n_nationkey = c.c_nationkey CROSS JOIN (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s JOIN {lake}.nation sn ON sn.n_nationkey = s.s_nationkey WHERE sn.n_name = 'GERMANY') g CROSS JOIN (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s JOIN {lake}.nation sn ON sn.n_nationkey = s.s_nationkey WHERE sn.n_name = 'FRANCE') f WHERE cn.n_name IN ('FRANCE', 'GERMANY') ORDER BY o.o_orderkey LIMIT {rows}"
            ),
            "o.o_orderkey",
            "o.s_suppkey",
            "1995-06-01",
        )],
        Delta::LineitemGreenPart => vec![dated(
            &format!(
                "SELECT p.p_partkey, ps.ps_suppkey, o.o_orderkey FROM (SELECT p_partkey FROM {lake}.part WHERE p_name LIKE '%green%' ORDER BY p_partkey LIMIT 1) p JOIN (SELECT ps_partkey, min(ps_suppkey) AS ps_suppkey FROM {lake}.partsupp GROUP BY ps_partkey) ps ON ps.ps_partkey = p.p_partkey CROSS JOIN (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT {rows}) o"
            ),
            "o.p_partkey",
            "o.o_orderkey",
            "o.ps_suppkey",
            "1995-06-01",
            "1995-06-01",
            "1995-06-01",
        )],
        Delta::LineitemMail1994 => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem              SELECT o.o_orderkey, 1 AS l_partkey, 1 AS l_suppkey,                     {round} AS l_linenumber, 10.00 AS l_quantity,                     1000.00 AS l_extendedprice, 0.06 AS l_discount,                     0.02 AS l_tax, 'R' AS l_returnflag, 'F' AS l_linestatus,                     DATE '1994-02-01' AS l_shipdate,                     DATE '1994-02-02' AS l_commitdate,                     DATE '1994-02-03' AS l_receiptdate,                     'DELIVER IN PERSON' AS l_shipinstruct,                     'MAIL' AS l_shipmode, 'bench' AS l_comment              FROM (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT {rows}) o"
        )],
        Delta::LineitemPromoSept1995 => vec![dated(
            &format!(
                "SELECT p.p_partkey, o.o_orderkey                  FROM (SELECT p_partkey FROM {lake}.part                        WHERE p_type LIKE 'PROMO%' ORDER BY p_partkey LIMIT 1) p                  CROSS JOIN (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey                             LIMIT {rows}) o"
            ),
            "o.p_partkey",
            "o.o_orderkey",
            "1",
            "1995-09-15",
            "1995-09-15",
            "1995-09-15",
        )],
        Delta::PartSuppBenchGroup => vec![
            // One fresh (brand, type, size) output group per round.  Do not
            // skip suppliers by round offset: at SF0.1 there are only 1,000
            // suppliers before filtering, so a second round offset by the
            // requested 1,000 rows would select none.
            format!(
                "INSERT OR REPLACE INTO {lake}.part \
                 SELECT 900000000 + {round} * 100000 + s_suppkey, \
                        'bench part', 'Manufacturer#1', 'Brand#99', \
                        'BENCH TYPE {round}', 49, 'SM BOX', 1.00, 'bench' \
                 FROM (SELECT s_suppkey FROM {lake}.supplier \
                       WHERE s_comment NOT LIKE '%Customer%Complaints%' \
                       ORDER BY s_suppkey LIMIT {rows}) s"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.partsupp \
                 SELECT 900000000 + {round} * 100000 + s_suppkey, \
                        s_suppkey, 1, 1.00, 'bench' \
                 FROM (SELECT s_suppkey FROM {lake}.supplier \
                       WHERE s_comment NOT LIKE '%Customer%Complaints%' \
                       ORDER BY s_suppkey LIMIT {rows}) s"
            ),
        ],
        Delta::PartsuppMinCost => vec![format!(
            "INSERT OR REPLACE INTO {lake}.partsupp              SELECT p.p_partkey, s.s_suppkey, 1000, 0.01, 'bench'              FROM (SELECT p_partkey FROM {lake}.part                    WHERE p_size = 15 AND p_type LIKE '%BRASS' ORDER BY p_partkey LIMIT 1 OFFSET {round_index}) p              CROSS JOIN (               SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s                JOIN {lake}.nation n ON n.n_nationkey = s.s_nationkey                JOIN {lake}.region r ON r.r_regionkey = n.n_regionkey                WHERE r.r_name = 'EUROPE') s"
        )],
        Delta::LineitemBrazil1995 => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem              SELECT o.o_orderkey, p.p_partkey, s.s_suppkey, {round},                     10.00, 1000.00, 0.06, 0.02, 'R', 'F',                     DATE '1995-06-01' AS l_shipdate, DATE '1995-06-01' AS l_commitdate, DATE '1995-06-01' AS l_receiptdate,                     'DELIVER IN PERSON', 'AIR', 'bench'              FROM (SELECT o.o_orderkey FROM {lake}.orders o                    JOIN {lake}.customer c ON c.c_custkey = o.o_custkey                    JOIN {lake}.nation n ON n.n_nationkey = c.c_nationkey                    WHERE n.n_name = 'BRAZIL'                      AND o.o_orderdate >= DATE '1995-01-01'                      AND o.o_orderdate < DATE '1997-01-01' ORDER BY o.o_orderkey LIMIT {rows}) o              CROSS JOIN (SELECT p_partkey FROM {lake}.part                          WHERE p_type = 'ECONOMY ANODIZED STEEL' ORDER BY p_partkey LIMIT 1) p              CROSS JOIN (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s                          JOIN {lake}.nation n ON n.n_nationkey = s.s_nationkey                          WHERE n.n_name = 'BRAZIL') s"
        )],
        Delta::PartsuppEuropeBoost => vec![format!(
            "INSERT OR REPLACE INTO {lake}.partsupp              SELECT ps.ps_partkey, ps.ps_suppkey, 100000, ps.ps_supplycost, 'bench'              FROM {lake}.partsupp ps              JOIN {lake}.supplier s ON s.s_suppkey = ps.ps_suppkey              JOIN {lake}.nation n ON n.n_nationkey = s.s_nationkey              WHERE n.n_name = 'GERMANY' AND ps.ps_partkey % 997 = {round_index} % 997"
        )],
        Delta::OrdersForFirstCustomer => vec![format!(
            "INSERT OR REPLACE INTO {lake}.orders              SELECT 900000000 + {round} * 100000 + row_number() OVER (ORDER BY o.o_orderkey),                     c.c_custkey, 'O', 1000.00, DATE '1993-08-01', '1-URGENT',                     'Clerk#000000001', 0, 'bench'              FROM (SELECT c_custkey FROM {lake}.customer ORDER BY c_custkey LIMIT 1) c              CROSS JOIN (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT {rows}) o"
        )],
        Delta::Lineitem1996Supplier => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem              SELECT o.o_orderkey, 1, s.s_suppkey, {round}, 10.00, 100000.00,                     0.06, 0.02, 'R', 'F', DATE '1996-02-01' AS l_shipdate, DATE '1996-02-01' AS l_commitdate,                     DATE '1996-02-01' AS l_receiptdate, 'DELIVER IN PERSON', 'AIR', 'bench'              FROM (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT {rows}) o              CROSS JOIN (SELECT min(s_suppkey) AS s_suppkey FROM {lake}.supplier) s"
        )],
        Delta::LineitemCheapForestPart => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem \
             SELECT o.o_orderkey, x.ps_partkey, x.ps_suppkey, {round}, 1.00, 1000.00, \
                    0.06, 0.02, 'R', 'F', DATE '1995-06-01' AS l_shipdate, \
                    DATE '1995-06-01' AS l_commitdate, \
                    DATE '1995-06-01' AS l_receiptdate, \
                    'DELIVER IN PERSON', 'AIR', 'bench' \
             FROM (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT 50) o \
             CROSS JOIN (SELECT ps.ps_partkey AS ps_partkey, \
                                ps.ps_suppkey AS ps_suppkey \
                         FROM {lake}.partsupp ps \
                         JOIN {lake}.part p ON p.p_partkey = ps.ps_partkey \
                         WHERE p.p_brand = 'Brand#23' \
                           AND p.p_container = 'MED BOX' \
                         ORDER BY ps.ps_partkey, ps.ps_suppkey LIMIT 1) x"
        )],
        Delta::LineitemThresholdOrder => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem              SELECT o.o_orderkey, 1 AS l_partkey, 1 AS l_suppkey, 900 + row_number() OVER (ORDER BY d.o_orderkey),                     10.00, 1000.00, 0.06, 0.02, 'R', 'F',                     DATE '1994-03-01' AS l_shipdate, DATE '1994-03-01' AS l_commitdate, DATE '1994-03-01' AS l_receiptdate,                     'DELIVER IN PERSON', 'AIR', 'bench'              FROM (SELECT l_orderkey AS o_orderkey FROM {lake}.lineitem                    GROUP BY l_orderkey HAVING sum(l_quantity) < 100                    ORDER BY l_orderkey LIMIT 1) o              CROSS JOIN (SELECT o_orderkey FROM {lake}.orders ORDER BY o_orderkey LIMIT {rows}) d"
        )],
        Delta::PartsuppForestCanada => vec![
            // Add a fresh Canada supplier rather than relying on the
            // generated data still having a supplier without a qualifying
            // forest partsupp; a new s_name always changes Q20's result.
            format!(
                "INSERT OR REPLACE INTO {lake}.supplier \
                 SELECT 900000000 + {round}, 'bench-canada-{round}', 'bench address', \
                        n.n_nationkey, '000-000-0000', 1000.00, 'bench' \
                 FROM {lake}.nation n WHERE n.n_name = 'CANADA'"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.partsupp \
                 SELECT p.p_partkey, 900000000 + {round}, 100000, 1.00, 'bench' \
                 FROM (SELECT p_partkey FROM {lake}.part \
                       WHERE p_name LIKE 'forest%' \
                       ORDER BY p_partkey LIMIT 1 OFFSET {round_index}) p"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.lineitem \
                 SELECT 900000000 + {round} * 100000 + 7, ps.ps_partkey, ps.ps_suppkey, \
                        1 AS l_linenumber, 1.00 AS l_quantity, \
                        1.00 AS l_extendedprice, 0.00 AS l_discount, \
                        0.00 AS l_tax, 'R', 'F', \
                        DATE '1994-06-01' AS l_shipdate, \
                        DATE '1994-06-02' AS l_commitdate, \
                        DATE '1994-06-03' AS l_receiptdate, \
                        'DELIVER IN PERSON', 'AIR', 'bench' \
                 FROM {lake}.partsupp ps \
                 WHERE ps.ps_suppkey = 900000000 + {round}"
            ),
        ],
        Delta::OrdersWithWaitingLines => vec![
            format!(
                "INSERT OR REPLACE INTO {lake}.orders SELECT 900000000 + {round} * 100000 + row_number() OVER (ORDER BY c.c_custkey), c.c_custkey, 'F', 1000.00, DATE '1994-01-01', '1-URGENT', 'Clerk#000000001', 0, 'bench' FROM (SELECT c_custkey FROM {lake}.customer ORDER BY c_custkey LIMIT 1) c CROSS JOIN (SELECT min(s_suppkey) AS dummy FROM {lake}.supplier) s"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.lineitem                  SELECT 900000000 + {round} * 100000 + 1, 1 AS l_partkey, s_suppkey, 1 AS l_linenumber,                         10.00, 1000.00, 0.06, 0.02, 'R', 'F',                         DATE '1994-01-01', DATE '1994-01-02', DATE '1994-01-10',                         'DELIVER IN PERSON', 'AIR', 'bench'                  FROM (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s                        JOIN {lake}.nation n ON n.n_nationkey = s.s_nationkey                        WHERE n.n_name = 'SAUDI ARABIA') ga"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.lineitem \
                 SELECT 900000000 + {round} * 100000 + 1, 2 AS l_partkey, gb_key, \
                        2 AS l_linenumber, 10.00, 1000.00, 0.06, 0.02, 'R', 'F', \
                        DATE '1994-01-05' AS l_shipdate, \
                        DATE '1994-01-06' AS l_commitdate, \
                        DATE '1994-01-06' AS l_receiptdate, \
                        'DELIVER IN PERSON', 'AIR', 'bench' \
                 FROM (SELECT s_suppkey AS gb_key FROM {lake}.supplier \
                       WHERE s_suppkey <> ( \
                         SELECT min(s.s_suppkey) FROM {lake}.supplier s \
                         JOIN {lake}.nation n ON n.n_nationkey = s.s_nationkey \
                         WHERE n.n_name = 'SAUDI ARABIA') \
                       ORDER BY s_suppkey LIMIT 1) gb"
            ),
        ],
        Delta::CustomerHighBalance => vec![format!(
            "INSERT OR REPLACE INTO {lake}.customer              SELECT 900000000 + {round} * 100000, 'bench' AS c_name, 'bench address',                     (SELECT min(n_nationkey) FROM {lake}.nation), '13-9',                     100000.00, 'BUILDING', 'bench' AS c_comment"
        )],
    }
}

async fn apply_delta(
    query: &BenchQuery,
    management: &SessionContext,
    namespace: &str,
    rows: usize,
    round: usize,
    round_index: usize,
) -> Result<BTreeMap<String, u64>> {
    let lake = format!("lakesoul.{namespace}");
    let statements = delta_statements(query, &lake, rows, round, round_index);
    let mut observed = BTreeMap::new();
    for statement in statements {
        let table = written_table(&statement, &lake)?;
        let batches = management.sql(&statement).await?.collect().await?;
        let count = written_rows(&batches)?;
        *observed.entry(table).or_insert(0) += count;
    }
    Ok(observed)
}

/// The source table an `INSERT OR REPLACE INTO <lake>.<table>` targets.
fn written_table(statement: &str, lake: &str) -> Result<String> {
    let marker = format!("INTO {lake}.");
    let rest = statement
        .split_once(marker.as_str())
        .map(|(_, rest)| rest)
        .ok_or_else(|| anyhow!("delta statement has no target after {marker:?}"))?;
    let table: String = rest
        .chars()
        .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
        .collect();
    ensure!(
        !table.is_empty(),
        "delta statement has an empty target table"
    );
    Ok(table)
}

/// Actual rows written by one management DML statement, from its `count`
/// batch column.
fn written_rows(batches: &[RecordBatch]) -> Result<u64> {
    let mut total = 0_u64;
    for batch in batches {
        let Some(column) = batch.column_by_name("count") else {
            continue;
        };
        let values = column
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                anyhow!("management write returned a non-UInt64 count column")
            })?;
        total += values.values().iter().sum::<u64>();
    }
    Ok(total)
}

fn format_writes(writes: &BTreeMap<String, u64>) -> String {
    writes
        .iter()
        .map(|(table, count)| format!("{table}:{count}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// The target's rows as text, sorted, for a "the delta changed something"
/// comparison between rounds.
async fn target_rows(
    client: &Client,
    query: &BenchQuery,
    table: &str,
) -> Result<Vec<Vec<String>>> {
    let rows = client
        .query(
            &format!("SELECT {} FROM {table}", text_projection(query)),
            &[],
        )
        .await?;
    let mut rows = rows
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|index| row.get::<_, Option<String>>(index).unwrap_or_default())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort();
    Ok(rows)
}

/// The select list cast to text, so every value deserializes as a string.
/// Splits on top-level commas only (a comparison cast may carry its own).
fn text_projection(query: &BenchQuery) -> String {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for character in query.columns.chars() {
        match character {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current = String::new();
                continue;
            }
            _ => {}
        }
        current.push(character);
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
        .iter()
        .map(|column| {
            // Drop a top-level trailing alias (`expr AS name`).
            let mut depth = 0usize;
            let mut end = column.len();
            let bytes = column.as_bytes();
            let mut index = 0;
            while index < bytes.len() {
                let character = bytes[index] as char;
                match character {
                    '(' => depth += 1,
                    ')' => depth -= 1,
                    'A' if depth == 0
                        && index > 0
                        && bytes[index - 1] == b' '
                        && column[index..].len() >= 3
                        && column[index..index + 3].eq_ignore_ascii_case("AS ") =>
                    {
                        end = index;
                        break;
                    }
                    _ => {}
                }
                index += 1;
            }
            format!("({})::text", column[..end].trim())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn verification_mode(query: &BenchQuery) -> &'static str {
    match query.name {
        "q08" | "q14" | "q17" => "numeric-tolerance-on-displayed-value",
        _ => "bidirectional-EXCEPT-ALL",
    }
}

async fn verify(
    client: &Client,
    query: &BenchQuery,
    inc: &str,
    full: &str,
) -> Result<()> {
    // Q08/Q14/Q17 compare the displayed (rounded/cast) numeric column with
    // the documented tolerance; every other query uses bidirectional
    // EXCEPT ALL over all columns.  The numeric bound applies after the
    // displayed rounding, not to the raw floating-point value.
    let tolerance = match query.name {
        "q08" => Some(1e-4_f64),
        "q14" => Some(1e-10_f64),
        "q17" => Some(1e-4_f64),
        _ => None,
    };
    if let Some(tolerance) = tolerance {
        let left = target_rows(client, query, inc).await?;
        let right = target_rows(client, query, full).await?;
        ensure!(
            left.len() == right.len(),
            "{}: {inc} has {} rows, {full} has {} rows",
            query.name,
            left.len(),
            right.len()
        );
        for (left_row, right_row) in left.iter().zip(&right) {
            ensure!(
                left_row.len() == right_row.len()
                    && left_row[..left_row.len() - 1] == right_row[..right_row.len() - 1],
                "{}: key mismatch between {inc} and {full}: {left_row:?} vs {right_row:?}",
                query.name
            );
            let left_value: f64 = left_row
                .last()
                .ok_or_else(|| anyhow!("{}: empty row", query.name))?
                .parse()
                .with_context(|| {
                    format!("{}: parse numeric value from {left_row:?}", query.name)
                })?;
            let right_value: f64 = right_row
                .last()
                .ok_or_else(|| anyhow!("{}: empty row", query.name))?
                .parse()
                .with_context(|| {
                    format!("{}: parse numeric value from {right_row:?}", query.name)
                })?;
            let difference = (left_value - right_value).abs();
            ensure!(
                difference <= tolerance + 1e-12,
                "{}: numeric difference {difference:e} exceeds {tolerance:e}: \
                 {left_row:?} vs {right_row:?}",
                query.name
            );
        }
        return Ok(());
    }
    for (left, right) in [(inc, full), (full, inc)] {
        let sql = format!(
            "SELECT count(*) FROM (SELECT {} FROM {left} \
             EXCEPT ALL SELECT {} FROM {right}) missing",
            query.columns, query.columns
        );
        let missing: i64 = client.query_one(&sql, &[]).await?.get(0);
        if missing != 0 {
            let text_columns = text_projection(query);
            for (a, b) in [(left, right), (right, left)] {
                let sample = client
                    .query(
                        &format!(
                            "SELECT {text_columns} FROM (SELECT {} FROM {a} \
                             EXCEPT ALL SELECT {} FROM {b}) diff LIMIT 5",
                            query.columns, query.columns
                        ),
                        &[],
                    )
                    .await?;
                for row in &sample {
                    let values = (0..row.len())
                        .map(|index| {
                            row.get::<_, Option<String>>(index).unwrap_or_default()
                        })
                        .collect::<Vec<_>>();
                    eprintln!(
                        "tpch-ivm {}: sample diff {a} only: {values:?}",
                        query.name
                    );
                }
            }
        }
        ensure!(
            missing == 0,
            "{}: {left} differs from {right} by {missing} rows",
            query.name
        );
    }
    Ok(())
}

/// Fail the benchmark when the query's incremental target (or one of its
/// derived steps) is a Tier-2 full-recompute fallback: those numbers would
/// measure a full recompute instead of incremental maintenance.
async fn ensure_incremental(
    harness: &support::Harness,
    query: &BenchQuery,
    inc: &str,
) -> Result<()> {
    let prefix = format!("{inc}__");
    let full = format!("tpch_ivm_{}_full", query.name);
    let fallbacks = harness
        .ivm_fallbacks()
        .await?
        .into_iter()
        .filter(|(name, _)| name == inc || name.starts_with(&prefix))
        .collect::<Vec<_>>();
    ensure!(
        fallbacks.is_empty(),
        "{}: the benchmark target fell back to full recompute: {fallbacks:?}",
        query.name
    );
    let expected = support::tpch::TPCH_HASH_BUCKETS.to_string();
    let wrong_buckets = harness
        .table_hash_buckets()
        .await?
        .into_iter()
        .filter(|(name, _)| {
            name == inc
                || name.starts_with(&prefix)
                || *name == full
                || name.contains("__ivm_")
                || name.starts_with("tpch_ivm_")
        })
        .filter(|(_, buckets)| *buckets != expected)
        .collect::<Vec<_>>();
    ensure!(
        wrong_buckets.is_empty(),
        "{}: benchmark tables must all have hashBucketNum={expected}; got {wrong_buckets:?}",
        query.name
    );
    Ok(())
}

fn percentile(values: &mut [Duration], percentile: usize) -> Duration {
    values.sort_unstable();
    let index = values
        .len()
        .saturating_mul(percentile)
        .div_ceil(100)
        .saturating_sub(1)
        .min(values.len().saturating_sub(1));
    values.get(index).copied().unwrap_or_default()
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

type MetadataCounts = (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64);

fn ensure_eq<T, U>(label: impl std::fmt::Display, actual: T, expected: U) -> Result<()>
where
    T: PartialEq<U> + std::fmt::Debug,
    U: std::fmt::Debug,
{
    if actual == expected {
        Ok(())
    } else {
        anyhow::bail!("{label}: expected {expected:?}, got {actual:?}")
    }
}

async fn metadata_counts_for(
    namespace: &str,
    table_ids: &[String],
) -> Result<MetadataCounts> {
    let meta = lakesoul_metadata::MetaDataClient::from_env()
        .await
        .map_err(|error| anyhow!("{error:?}"))?;
    let pool = meta.pooled_client();
    let client = {
        let guard = pool.lock().await;
        guard.clone()
    };
    let rows = client
        .query(
            "select
               (select count(*) from public.namespace where namespace = $1),
               (select count(*) from public.table_info where table_namespace = $1),
               (select count(*) from public.table_name_id where table_namespace = $1),
               (select count(*) from public.table_path_id where table_namespace = $1),
               (select count(*) from public.partition_info where table_id = any($2::text[])),
               (select count(*) from public.data_commit_info where table_id = any($2::text[])),
               (select count(*) from ivm.views where view_id = any($2::text[])),
               (select count(*) from ivm.cursors where view_id = any($2::text[])),
               (select count(*) from ivm.epochs where view_id = any($2::text[])),
               (select count(*) from ivm.states where view_id = any($2::text[])),
               (select count(*) from ivm.view_commits where view_id = any($2::text[])),
               (select count(*) from ivm.view_partitions where view_id = any($2::text[]))",
            lakesoul_metadata::QueryType::RO,
            &[&namespace, &table_ids.to_vec()],
        )
        .await
        .map_err(|error| anyhow!("metadata counts for {namespace}: {error}"))?;
    let row = rows
        .first()
        .ok_or_else(|| anyhow!("metadata counts query returned no row"))?;
    Ok((
        row.try_get(0)?,
        row.try_get(1)?,
        row.try_get(2)?,
        row.try_get(3)?,
        row.try_get(4)?,
        row.try_get(5)?,
        row.try_get(6)?,
        row.try_get(7)?,
        row.try_get(8)?,
        row.try_get(9)?,
        row.try_get(10)?,
        row.try_get(11)?,
    ))
}

fn manifest_namespace_and_source_ids(
    root: &std::path::Path,
) -> Result<(String, Vec<String>)> {
    let raw = std::fs::read_to_string(root.join("manifest.json"))
        .with_context(|| format!("read {}/manifest.json", root.display()))?;
    let manifest: serde_json::Value = serde_json::from_str(&raw)?;
    let namespace = manifest["namespace"]
        .as_str()
        .context("manifest namespace")?
        .to_string();
    let ids = manifest["sources"]
        .as_array()
        .context("manifest sources")?
        .iter()
        .map(|source| {
            source["table_id"]
                .as_str()
                .context("manifest source table_id")
                .map(str::to_string)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((namespace, ids))
}

async fn bootstrap_q03_views(
    harness: &support::Harness,
) -> Result<(String, Vec<String>)> {
    let select = Q03.select.replace("{{SF}}", "0.1");
    let query = &BenchQuery {
        select: Box::leak(select.into_boxed_str()),
        ..Q03
    };
    let inc = format!("tpch_ivm_{}_inc", query.name);
    let full = format!("tpch_ivm_{}_full", query.name);
    create_query_targets(&harness.lake, query, &inc, &full).await?;
    harness
        .lake
        .batch_execute("SET lakesoul.ivm.enabled = on")
        .await?;
    harness
        .lake
        .execute(&format!("INSERT INTO {inc} {}", query.select), &[])
        .await?;
    let view_ids = harness.ivm_view_ids_for_prefix(&inc).await?;
    ensure!(
        view_ids.len() >= 2,
        "join query must register target and derived IVM views; got {view_ids:?}"
    );
    Ok((inc, view_ids))
}

fn sf01_config(
    fixture_dir: Option<std::path::PathBuf>,
    fixture_drop: bool,
) -> TpchConfig {
    TpchConfig {
        scale: "0.1",
        layout: "pk",
        cache: false,
        fixture_dir,
        fixture_drop,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_q16_default_rounds_and_observed_delta_sizes() -> Result<()> {
    support::run_tpch_suite(sf01_config(None, false), |h| {
        Box::pin(async move {
            // Q16 alone at SF0.1 with defaults: both rounds must change the
            // result and the replay verifies each round against recomputation.
            run_query(h, &Q16, 2, 1_000, 1_300, "0.1").await?;

            let q02 = apply_delta(&Q02, h.management(), &h.lake_namespace, 1_000, 200, 0)
                .await?;
            ensure_eq(
                "q02 observed writes",
                q02,
                BTreeMap::from([("partsupp".to_string(), 1)]),
            )?;
            let q17 =
                apply_delta(&Q17, h.management(), &h.lake_namespace, 1_000, 1_700, 0)
                    .await?;
            let q17_rows = *q17.get("lineitem").unwrap_or(&0);
            ensure!(
                q17_rows > 0 && q17_rows <= 50,
                "q17 should write at most its 50-order LIMIT, got {q17_rows}"
            );
            let q21 =
                apply_delta(&Q21, h.management(), &h.lake_namespace, 1_000, 2_100, 0)
                    .await?;
            ensure_eq("q21 orders", *q21.get("orders").unwrap_or(&0), 1)?;
            ensure_eq("q21 lineitems", *q21.get("lineitem").unwrap_or(&0), 2)?;
            let q22 =
                apply_delta(&Q22, h.management(), &h.lake_namespace, 1_000, 2_200, 0)
                    .await?;
            ensure_eq("q22 customers", *q22.get("customer").unwrap_or(&0), 1)?;
            let q11 =
                apply_delta(&Q11, h.management(), &h.lake_namespace, 1_000, 1_100, 0)
                    .await?;
            let q11_rows = *q11.get("partsupp").unwrap_or(&0);
            ensure!(
                q11_rows > 0 && q11_rows < 1_000,
                "q11 uses a modulo predicate, not the 1,000-row request; got {q11_rows}"
            );
            h.finish_tpch_query("delta_sizes").await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_create_reuse_drop_fixture_reclaims_everything() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("fixture");
    support::run_tpch_suite(sf01_config(Some(root.clone()), false), |h| {
        let root = root.clone();
        Box::pin(async move {
            ensure!(root.join("manifest.json").is_file(), "manifest written");
            ensure!(root.join("warehouse").is_dir(), "fixture warehouse created");
            h.finish_tpch_query("create_check").await?;
            Ok(())
        })
    })
    .await?;
    let (namespace, source_ids) = manifest_namespace_and_source_ids(&root)?;
    let created = metadata_counts_for(&namespace, &source_ids).await?;
    ensure!(
        created.0 == 1
            && created.1 > 0
            && created.2 > 0
            && created.3 > 0
            && created.4 > 0
            && created.5 > 0,
        "created fixture metadata should exist before drop: {created:?}"
    );

    support::run_tpch_suite(sf01_config(Some(root.clone()), true), |_h| {
        Box::pin(async move { Ok(()) })
    })
    .await?;
    ensure!(
        !root.exists(),
        "fixture directory must be removed only after namespace reclamation"
    );
    let after = metadata_counts_for(&namespace, &source_ids).await?;
    ensure_eq(
        "reused fixture drop must clear namespace, table, partition, commit, IVM and ownership rows",
        after,
        (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
    )?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_join_finish_and_retry_cleans_ivm_metadata() -> Result<()> {
    let final_capture: Arc<std::sync::Mutex<Option<(String, Vec<String>)>>> =
        Arc::new(std::sync::Mutex::new(None));
    support::run_tpch_suite(sf01_config(None, false), |h| {
        let final_capture = Arc::clone(&final_capture);
        Box::pin(async move {
            for attempt in 0..2 {
                let (inc, view_ids) = bootstrap_q03_views(h).await?;
                let before = h.ivm_bookkeeping_counts(&view_ids).await?;
                ensure!(
                    before.0 > 0
                        && before.1 > 0
                        && before.2 > 0
                        && before.3 > 0
                        && before.5 > 0
                        && before.6 > 0,
                    "attempt {attempt}: join bootstrap must register views, cursors, epochs, states, commit ownership and partition ownership; got {before:?}"
                );
                h.finish_tpch_query("q03").await?;
                let after = h.ivm_bookkeeping_counts(&view_ids).await?;
                ensure_eq(
                    format!("attempt {attempt} join finish cleanup"),
                    after,
                    (0, 0, 0, 0, 0, 0, 0),
                )?;
                ensure!(
                    h.meta()
                        .get_table_info_by_table_name(&inc, &h.lake_namespace)
                        .await?
                        .is_none(),
                    "attempt {attempt}: target table metadata must be gone after finish"
                );
            }
            // Leave a written join target for suite teardown to remove, so
            // final teardown is checked for ownership records too.
            let (_inc, view_ids) = bootstrap_q03_views(h).await?;
            let before = h.ivm_bookkeeping_counts(&view_ids).await?;
            ensure!(
                before.0 > 0 && before.5 > 0 && before.6 > 0,
                "teardown target must have view, commit and partition ownership: {before:?}"
            );
            *final_capture.lock().unwrap() =
                Some((h.lake_namespace.clone(), view_ids));
            Ok(())
        })
    })
    .await?;
    let (namespace, view_ids) = final_capture
        .lock()
        .unwrap()
        .clone()
        .context("captured final teardown view ids")?;
    let after = metadata_counts_for(&namespace, &view_ids).await?;
    ensure_eq(
        "final teardown must clear namespace, table, partition, commit, IVM bookkeeping and ownership rows",
        after,
        (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
    )?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_failure_teardown_cleans_ivm_metadata() -> Result<()> {
    let captured: Arc<
        std::sync::Mutex<Option<(String, Vec<String>, std::path::PathBuf)>>,
    > = Arc::new(std::sync::Mutex::new(None));
    let result = support::run_tpch_suite(sf01_config(None, false), |h| {
        let captured = Arc::clone(&captured);
        Box::pin(async move {
            let (_inc, view_ids) = bootstrap_q03_views(h).await?;
            let before = h.ivm_bookkeeping_counts(&view_ids).await?;
            ensure!(
                before.0 > 0 && before.5 > 0 && before.6 > 0,
                "failure target must have view, commit and partition ownership: {before:?}"
            );
            *captured.lock().unwrap() =
                Some((h.lake_namespace.clone(), view_ids, h.warehouse_dir.clone()));
            anyhow::bail!("injected failure after registering IVM views")
        })
    })
    .await;
    ensure!(result.is_err(), "injected suite failure must propagate");
    let (namespace, view_ids, warehouse) = captured
        .lock()
        .unwrap()
        .clone()
        .context("captured IVM view ids")?;
    let after = metadata_counts_for(&namespace, &view_ids).await?;
    ensure_eq(
        "failure teardown must clear namespace, table, partition, commit, IVM and ownership rows",
        after,
        (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
    )?;
    ensure!(
        !warehouse.exists(),
        "failure teardown must remove the disposable warehouse"
    );
    Ok(())
}

async fn q06_revenue(h: &support::Harness) -> Result<f64> {
    let row = h
        .lake
        .query_one(
            "SELECT CAST(SUM(CAST(l_extendedprice * l_discount AS DECIMAL(18,2))) AS DOUBLE PRECISION) \
             FROM lineitem \
             WHERE l_shipdate >= DATE '1994-01-01' \
               AND l_shipdate < DATE '1995-01-01' \
               AND l_discount BETWEEN 0.05 AND 0.07 \
               AND l_quantity < 24",
            &[],
        )
        .await?;
    Ok(row.try_get::<_, Option<f64>>(0)?.unwrap_or(0.0))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_disposable_and_persistent_reset_prevents_q01_leak_into_q06()
-> Result<()> {
    let persistent_temp = tempfile::tempdir()?;
    let persistent_root = persistent_temp.path().join("fixture");
    for (label, fixture_dir) in [
        ("disposable", None),
        ("persistent", Some(persistent_root.clone())),
    ] {
        let drop_fixture = fixture_dir.is_some();
        support::run_tpch_suite(sf01_config(fixture_dir, drop_fixture), |h| {
            Box::pin(async move {
                let base = q06_revenue(h).await?;
                // Q01's two default rounds add 2,000 Q06-qualifying lineitems:
                // 2 * 1000 * 1000 * 0.06 = 120,000.
                apply_delta(&Q01, h.management(), &h.lake_namespace, 1_000, 200, 0)
                    .await?;
                apply_delta(&Q01, h.management(), &h.lake_namespace, 1_000, 201, 1)
                    .await?;
                let shifted = q06_revenue(h).await?;
                ensure!(
                    (shifted - base - 120_000.0).abs() < 1.0,
                    "Q01 delta should raise Q06 revenue by 120,000: base={base} shifted={shifted}"
                );
                h.finish_tpch_query("q01").await?;
                let restored = q06_revenue(h).await?;
                ensure!(
                    (restored - base).abs() < 1e-6,
                    "{label}: Q06 base revenue must be restored after Q01: base={base} restored={restored}"
                );
                Ok(())
            })
        })
        .await
        .with_context(|| format!("{label} source reset case"))?;
        if drop_fixture {
            ensure!(
                !persistent_root.exists(),
                "drop_fixture must remove persistent fixture after case"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual TPC-H IVM regression; materializes the TPC-H fixture"]
async fn tpch_ivm_fixture_lock_rejects_concurrent_opener() -> Result<()> {
    use tokio::sync::oneshot;

    const PEER_TIMEOUT: Duration = Duration::from_secs(120);
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("fixture");
    support::run_tpch_suite(sf01_config(Some(root.clone()), false), |_h| {
        Box::pin(async move { Ok(()) })
    })
    .await?;
    let (namespace, source_ids) = manifest_namespace_and_source_ids(&root)?;
    let base_counts = metadata_counts_for(&namespace, &source_ids).await?;

    // Main scenario: pause a run after its source delta, then a second opener
    // must fail before it can reset the paused run's sources or targets.
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let first_root = root.clone();
    let first = support::run_tpch_suite(sf01_config(Some(first_root), false), move |h| {
        Box::pin(async move {
            apply_delta(&Q22, h.management(), &h.lake_namespace, 1_000, 2_200, 0).await?;
            started_tx.send(()).map_err(|_| {
                anyhow!("lock-test peer disappeared before start notification")
            })?;
            tokio::time::timeout(PEER_TIMEOUT, release_rx)
                .await
                .context("timed out waiting for lock-test peer to release suite")?
                .map_err(|_| anyhow!("lock-test peer ended without releasing suite"))?;
            h.finish_tpch_query("lock").await?;
            Ok(())
        })
    });
    let second_root = root.clone();
    let second = async move {
        let outcome: Result<(String, Vec<String>)> = async {
            tokio::time::timeout(PEER_TIMEOUT, started_rx)
                .await
                .context("timed out waiting for first suite to pause after delta")?
                .map_err(|_| anyhow!("first suite ended before pausing after delta"))?;
            let during = metadata_counts_for(&namespace, &source_ids).await?;
            ensure!(
                during.5 > base_counts.5,
                "paused run's source delta should be visible: base={base_counts:?} during={during:?}"
            );
            let second_result =
                support::run_tpch_suite(sf01_config(Some(second_root), false), |_h| {
                    Box::pin(async move { Ok(()) })
                })
                .await;
            ensure!(
                second_result.is_err(),
                "second opener must fail while the fixture lock is held"
            );
            let error = format!("{:#}", second_result.unwrap_err());
            ensure!(
                error.contains("already in use"),
                "unexpected second-opener error: {error}"
            );
            let after_second = metadata_counts_for(&namespace, &source_ids).await?;
            ensure_eq(
                "second opener must not reset the paused run's sources",
                after_second,
                during,
            )?;
            Ok::<_, anyhow::Error>((namespace, source_ids))
        }
        .await;
        // Always release the peer, including on an early second-side error.
        let _ = release_tx.send(());
        outcome
    };
    let (first_result, second_result) = tokio::join!(first, second);
    first_result?;
    let (namespace, source_ids) = second_result?;

    // First-side error before the start notification: the dropped sender must
    // wake the peer promptly and both suites must still clean up.
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let first_root = root.clone();
    let first =
        support::run_tpch_suite(sf01_config(Some(first_root), false), move |_h| {
            Box::pin(async move {
                // Move the sender into this suite so it drops (waking the
                // peer) when the injected failure returns before notification.
                let _started_tx = started_tx;
                anyhow::bail!("injected first-side failure before start notification")
            })
        });
    let second = async move {
        let started = tokio::time::timeout(PEER_TIMEOUT, started_rx)
            .await
            .context("waiting for failed first suite hung")?;
        ensure!(
            started.is_err(),
            "first sender should drop when the suite fails before notification"
        );
        Ok::<_, anyhow::Error>(())
    };
    let (first_result, second_result) = tokio::join!(first, second);
    let first_error = format!("{:#}", first_result.expect_err("injected first failure"));
    ensure!(
        first_error.contains("injected first-side failure before start notification"),
        "unexpected first-side error: {first_error}"
    );
    second_result?;
    ensure!(
        root.exists(),
        "regular fixture failure must retain fixture files"
    );

    // Second-side error before release: first must still be released and clean
    // up promptly instead of lingering until its suite timeout.
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let first_root = root.clone();
    let first = support::run_tpch_suite(sf01_config(Some(first_root), false), move |h| {
        Box::pin(async move {
            started_tx.send(()).map_err(|_| {
                anyhow!("release-test peer disappeared before notification")
            })?;
            tokio::time::timeout(PEER_TIMEOUT, release_rx)
                .await
                .context("timed out waiting for release after second-side failure")?
                .map_err(|_| {
                    anyhow!("second-side failure did not release first suite")
                })?;
            h.finish_tpch_query("lock-release").await?;
            Ok(())
        })
    });
    let second = async move {
        let outcome: Result<()> = async {
            tokio::time::timeout(PEER_TIMEOUT, started_rx)
                .await
                .context(
                    "timed out waiting for first suite before injected second failure",
                )?
                .map_err(|_| anyhow!("first suite ended before notification"))?;
            anyhow::bail!("injected second-side failure before release")
        }
        .await;
        let _ = release_tx.send(());
        outcome
    };
    let (first_result, second_result) = tokio::join!(first, second);
    let second_error =
        format!("{:#}", second_result.expect_err("injected second failure"));
    ensure!(
        second_error.contains("injected second-side failure before release"),
        "unexpected second-side error: {second_error}"
    );
    first_result?;

    support::run_tpch_suite(sf01_config(Some(root.clone()), true), |_h| {
        Box::pin(async move { Ok(()) })
    })
    .await?;
    ensure!(!root.exists(), "final drop removes fixture directory");
    let after_drop = metadata_counts_for(&namespace, &source_ids).await?;
    ensure_eq(
        "lock test final drop cleanup",
        after_drop,
        (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
    )?;
    Ok(())
}

#[test]
fn every_limited_delta_selector_has_total_order() {
    for (index, query) in QUERIES.iter().enumerate() {
        for round in 0..2 {
            let statements =
                delta_statements(query, "lake", 1_000, 100 * (index + 1) + round, round);
            for statement in statements {
                let limits = statement.matches(" LIMIT ").count();
                if limits == 0 {
                    continue;
                }
                let order_bys = statement.matches("ORDER BY").count();
                assert!(
                    order_bys >= limits,
                    "{} round {round}: every LIMIT selector must have a deterministic ORDER BY; got {order_bys} ORDER BY for {limits} LIMIT in {statement}",
                    query.name
                );
            }
        }
    }
}

#[test]
fn q10_limited_delta_selection_is_independent_of_partition_order() {
    use chrono::NaiveDate;
    use datafusion::arrow::array::{Date32Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemTable;

    let statements = delta_statements(&Q10, "lake", 1, 200, 0);
    let statement = statements.first().expect("q10 delta statement");
    let inner_start = statement.find("FROM (").expect("nested delta selector") + 6;
    let inner_end = statement.rfind(") o").expect("selector alias");
    let selector = statement[inner_start..inner_end]
        .trim()
        .replace("lake.orders", "orders");

    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let day = NaiveDate::from_ymd_opt(1993, 11, 1)
        .unwrap()
        .signed_duration_since(epoch)
        .num_days() as i32;
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_orderdate", DataType::Date32, false),
    ]));
    let batch = |keys: &[i64]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(keys.iter().copied())),
                Arc::new(Date32Array::from_iter_values(std::iter::repeat_n(
                    day,
                    keys.len(),
                ))),
            ],
        )
        .unwrap()
    };
    let select_key = |partitions: Vec<Vec<RecordBatch>>| {
        let table = Arc::new(MemTable::try_new(schema.clone(), partitions).unwrap());
        let context = SessionContext::new();
        context.register_table("orders", table).unwrap();
        let selector = selector.clone();
        async move {
            let batches = context.sql(&selector).await?.collect().await?;
            let mut keys = Vec::new();
            for batch in &batches {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .context("q10 key column")?;
                keys.extend(values.values().iter().copied());
            }
            Ok::<_, anyhow::Error>(keys)
        }
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let order_a = runtime
        .block_on(select_key(vec![vec![batch(&[1])], vec![batch(&[2])]]))
        .unwrap();
    let order_b = runtime
        .block_on(select_key(vec![vec![batch(&[2])], vec![batch(&[1])]]))
        .unwrap();
    assert_eq!(order_a, vec![1], "q10 must select the lowest order key");
    assert_eq!(
        order_b, order_a,
        "partition order must not change the selected row"
    );
}
