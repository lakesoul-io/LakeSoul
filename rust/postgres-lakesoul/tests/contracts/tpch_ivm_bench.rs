// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Manual TPC-H IVM refresh benchmark.
//!
//! This is intentionally `#[ignore]`d: it materializes the TPC-H fixture,
//! creates two targets per query, and runs warmup + measured refresh rounds.
//! Run it explicitly:
//!
//! ```text
//! LAKESOUL_TPCH_SCALE=0.1 cargo test --profile test-fast -p postgres-lakesoul \
//!     --test contracts tpch_ivm_refresh_benchmark -- --ignored --nocapture
//! ```
//!
//! The incremental target runs through `lakesoul.ivm.enabled = on`; the full
//! target is a plain table refreshed with `INSERT OVERWRITE` while IVM is off.
//! Both targets receive the same statement and the same source delta, so the
//! speedup measures the maintenance strategy rather than a different query.

use crate::support;
use crate::support::tpch::TpchConfig;

use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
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

const QUERIES: [&BenchQuery; 12] = [
    &Q01, &Q06, &Q03, &Q04, &Q05, &Q10, &Q19, &Q07, &Q09, &Q12, &Q14, &Q16,
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM benchmark; materializes the TPC-H fixture"]
async fn tpch_ivm_refresh_benchmark() -> Result<()> {
    let config = TpchConfig::from_env()?;
    support::run_tpch_suite(config, |h| {
        Box::pin(async move {
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
            // The harness caps statements at 60 s.  A SF10 keyed refresh can
            // build the per-file lookup indexes on its first window and take
            // longer than that; the benchmark measures the statement, so keep
            // it unbounded.
            h.lake.batch_execute("SET statement_timeout = 0").await?;
            let rounds = env_usize("LAKESOUL_TPCH_IVM_ROUNDS", 5);
            let warmup = env_usize("LAKESOUL_TPCH_IVM_WARMUP", 1);
            let change_rows = env_usize("LAKESOUL_TPCH_IVM_CHANGE_ROWS", 1_000);
            eprintln!(
                "tpch-ivm: scale={} layout={} cache={} rounds={} warmup={} \
                 change_rows={}",
                config.scale, config.layout, config.cache, rounds, warmup, change_rows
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
                    &h.lake,
                    h.management(),
                    &h.lake_namespace,
                    query,
                    rounds,
                    warmup,
                    change_rows,
                    100 * (index + 1),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn run_query(
    client: &Client,
    management: &SessionContext,
    namespace: &str,
    query: &BenchQuery,
    rounds: usize,
    warmup: usize,
    change_rows: usize,
    linenumber_base: usize,
) -> Result<()> {
    let inc = format!("tpch_ivm_{}_inc", query.name);
    let full = format!("tpch_ivm_{}_full", query.name);
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {inc}"))
        .await?;
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {full}"))
        .await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {inc} ({}, \"rowKinds\" TEXT NOT NULL, \
             __ivm_epoch BIGINT NOT NULL, PRIMARY KEY ({}))",
            query.ddl, query.primary_key
        ))
        .await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE {full} ({}, PRIMARY KEY ({}))",
            query.ddl, query.primary_key
        ))
        .await?;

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
    eprintln!("tpch-ivm {}: bootstrap={:.1}ms", query.name, ms(bootstrap));

    let mut incremental = Vec::with_capacity(rounds);
    let mut full_refresh = Vec::with_capacity(rounds);
    for round in 0..warmup + rounds {
        // A delta that does not change the result only measures empty-refresh
        // overhead: the incremental target would pass `EXCEPT ALL` without
        // maintaining anything.  Snapshot the result and require a change.
        let before = target_rows(client, query, &full).await?;
        let source_started = Instant::now();
        apply_delta(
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
        let after = target_rows(client, query, &full).await?;
        ensure!(
            before != after,
            "{}: the round's delta did not change the target; the query would \
             measure empty-refresh overhead",
            query.name
        );
        if round >= warmup {
            incremental.push(incr);
            full_refresh.push(full_time);
            eprintln!(
                "tpch-ivm {},round={},change_rows={},source_write={:.1}ms,\
                 incr={:.1}ms,full={:.1}ms,speedup={:.2}x",
                query.name,
                round - warmup,
                change_rows,
                ms(source_write),
                ms(incr),
                ms(full_time),
                full_time.as_secs_f64() / incr.as_secs_f64()
            );
        }
    }
    let incr_p50 = percentile(&mut incremental, 50);
    let full_p50 = percentile(&mut full_refresh, 50);
    eprintln!(
        "tpch-ivm {}: incr_p50={:.1}ms full_p50={:.1}ms speedup={:.2}x",
        query.name,
        ms(incr_p50),
        ms(full_p50),
        full_p50.as_secs_f64() / incr_p50.as_secs_f64()
    );
    Ok(())
}

async fn apply_delta(
    query: &BenchQuery,
    management: &SessionContext,
    namespace: &str,
    rows: usize,
    round: usize,
    round_index: usize,
) -> Result<()> {
    let lake = format!("lakesoul.{namespace}");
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
    let statements: Vec<String> = match query.delta {
        Delta::LineitemAfterMarch1995 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey FROM {lake}.orders o \
                 JOIN {lake}.customer c ON c.c_custkey = o.o_custkey \
                 WHERE c.c_mktsegment = 'BUILDING' \
                   AND o.o_orderdate < DATE '1995-03-15' LIMIT {rows}"
            ),
            "o.o_orderkey",
            "1",
            "1995-06-01",
        )],
        Delta::Lineitem1994 => vec![lineitem(
            &format!(
                "SELECT o.o_orderkey FROM {lake}.orders o \
                 WHERE o.o_orderdate < DATE '1995-03-15' LIMIT {rows}"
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
                     AND o.o_orderdate < DATE '1995-01-01' LIMIT {rows}\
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
                   AND o.o_orderdate < DATE '1994-01-01' LIMIT {rows}"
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
                     AND p_size BETWEEN 1 AND 5 LIMIT 1\
                 ) p \
                 CROSS JOIN (\
                   SELECT o_orderkey FROM {lake}.orders LIMIT {rows}\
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
                "SELECT o.o_orderkey, CASE WHEN cn.n_name = 'FRANCE' THEN g.s_suppkey ELSE f.s_suppkey END AS s_suppkey FROM (SELECT o_orderkey, o_custkey FROM {lake}.orders LIMIT 200000) o JOIN {lake}.customer c ON c.c_custkey = o.o_custkey JOIN {lake}.nation cn ON cn.n_nationkey = c.c_nationkey CROSS JOIN (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s JOIN {lake}.nation sn ON sn.n_nationkey = s.s_nationkey WHERE sn.n_name = 'GERMANY') g CROSS JOIN (SELECT min(s.s_suppkey) AS s_suppkey FROM {lake}.supplier s JOIN {lake}.nation sn ON sn.n_nationkey = s.s_nationkey WHERE sn.n_name = 'FRANCE') f WHERE cn.n_name IN ('FRANCE', 'GERMANY') LIMIT {rows}"
            ),
            "o.o_orderkey",
            "o.s_suppkey",
            "1995-06-01",
        )],
        Delta::LineitemGreenPart => vec![dated(
            &format!(
                "SELECT p.p_partkey, ps.ps_suppkey, o.o_orderkey FROM (SELECT p_partkey FROM {lake}.part WHERE p_name LIKE '%green%' LIMIT 1) p JOIN (SELECT ps_partkey, min(ps_suppkey) AS ps_suppkey FROM {lake}.partsupp GROUP BY ps_partkey) ps ON ps.ps_partkey = p.p_partkey CROSS JOIN (SELECT o_orderkey FROM {lake}.orders LIMIT {rows}) o"
            ),
            "o.p_partkey",
            "o.o_orderkey",
            "o.ps_suppkey",
            "1995-06-01",
            "1995-06-01",
            "1995-06-01",
        )],
        Delta::LineitemMail1994 => vec![format!(
            "INSERT OR REPLACE INTO {lake}.lineitem              SELECT o.o_orderkey, 1 AS l_partkey, 1 AS l_suppkey,                     {round} AS l_linenumber, 10.00 AS l_quantity,                     1000.00 AS l_extendedprice, 0.06 AS l_discount,                     0.02 AS l_tax, 'R' AS l_returnflag, 'F' AS l_linestatus,                     DATE '1994-02-01' AS l_shipdate,                     DATE '1994-02-02' AS l_commitdate,                     DATE '1994-02-03' AS l_receiptdate,                     'DELIVER IN PERSON' AS l_shipinstruct,                     'MAIL' AS l_shipmode, 'bench' AS l_comment              FROM (SELECT o_orderkey FROM {lake}.orders LIMIT {rows}) o"
        )],
        Delta::LineitemPromoSept1995 => vec![dated(
            &format!(
                "SELECT p.p_partkey, o.o_orderkey                  FROM (SELECT p_partkey FROM {lake}.part                        WHERE p_type LIKE 'PROMO%' LIMIT 1) p                  CROSS JOIN (SELECT o_orderkey FROM {lake}.orders                              LIMIT {rows}) o"
            ),
            "o.p_partkey",
            "o.o_orderkey",
            "1",
            "1995-09-15",
            "1995-09-15",
            "1995-09-15",
        )],
        Delta::PartSuppBenchGroup => vec![
            format!(
                "INSERT OR REPLACE INTO {lake}.part                  SELECT 900000000 + {round} * 100000 + s_suppkey,                         'bench part', 'Manufacturer#1', 'Brand#99',                         'BENCH TYPE', 49, 'SM BOX', 1.00, 'bench'                  FROM (SELECT s_suppkey FROM {lake}.supplier                        WHERE s_comment NOT LIKE '%Customer%Complaints%'                        ORDER BY s_suppkey LIMIT {rows} OFFSET {rows} * {round_index}) s"
            ),
            format!(
                "INSERT OR REPLACE INTO {lake}.partsupp                  SELECT 900000000 + {round} * 100000 + s_suppkey,                         s_suppkey, 1, 1.00, 'bench'                  FROM (SELECT s_suppkey FROM {lake}.supplier                        WHERE s_comment NOT LIKE '%Customer%Complaints%'                        ORDER BY s_suppkey LIMIT {rows} OFFSET {rows} * {round_index}) s"
            ),
        ],
    };
    for statement in statements {
        management.sql(&statement).await?.collect().await?;
    }
    Ok(())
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

async fn verify(
    client: &Client,
    query: &BenchQuery,
    inc: &str,
    full: &str,
) -> Result<()> {
    for (left, right) in [(inc, full), (full, inc)] {
        let sql = format!(
            "SELECT count(*) FROM (SELECT {} FROM {left} \
             EXCEPT ALL SELECT {} FROM {right}) missing",
            query.columns, query.columns
        );
        let missing: i64 = client.query_one(&sql, &[]).await?.get(0);
        if missing != 0 {
            let text_columns = text_projection(query);
            let sample = client
                .query(
                    &format!(
                        "SELECT {text_columns} FROM (SELECT {} FROM {left} \
                         EXCEPT ALL SELECT {} FROM {right}) diff LIMIT 5",
                        query.columns, query.columns
                    ),
                    &[],
                )
                .await?;
            for row in &sample {
                let values = (0..row.len())
                    .map(|index| row.get::<_, Option<String>>(index).unwrap_or_default())
                    .collect::<Vec<_>>();
                eprintln!("tpch-ivm {}: sample diff: {values:?}", query.name);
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
