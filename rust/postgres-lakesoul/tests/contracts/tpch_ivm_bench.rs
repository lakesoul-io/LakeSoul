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

/// The user-visible columns and DDL of one benchmark query.
struct BenchQuery {
    name: &'static str,
    select: &'static str,
    columns: &'static str,
    ddl: &'static str,
    primary_key: &'static str,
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
};

// The first join query: it exercises the decimal cast and the derived join.
const Q03: BenchQuery = BenchQuery {
    name: "q03",
    select: include_str!("../../../lakesoul-ivm/benchmarks/tpch/queries/q03.sql"),
    columns: "l_orderkey, revenue, o_orderdate, o_shippriority",
    ddl: "l_orderkey BIGINT NOT NULL, revenue DECIMAL(28,2), \
          o_orderdate DATE NOT NULL, o_shippriority INTEGER NOT NULL",
    primary_key: "l_orderkey",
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
};

const QUERIES: [&BenchQuery; 3] = [&Q01, &Q06, &Q03];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual TPC-H IVM benchmark; materializes the TPC-H fixture"]
async fn tpch_ivm_refresh_benchmark() -> Result<()> {
    let config = TpchConfig::from_env()?;
    support::run_tpch_suite(config, |h| {
        Box::pin(async move {
            h.lake
                .batch_execute("SET lakesoul.ivm.enabled = on")
                .await?;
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
        let source_started = Instant::now();
        apply_delta(management, namespace, change_rows, linenumber_base + round).await?;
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
    management: &SessionContext,
    namespace: &str,
    rows: usize,
    linenumber: usize,
) -> Result<()> {
    let lake = format!("lakesoul.{namespace}");
    management
        .sql(&format!(
            "INSERT INTO {lake}.lineitem \
             SELECT o.o_orderkey, 1 AS l_partkey, 1 AS l_suppkey, \
                    {linenumber} AS l_linenumber, 10.00 AS l_quantity, \
                    1000.00 AS l_extendedprice, 0.06 AS l_discount, \
                    0.02 AS l_tax, 'N' AS l_returnflag, 'O' AS l_linestatus, \
                    DATE '1995-06-01' AS l_shipdate, \
                    DATE '1995-06-01' AS l_commitdate, \
                    DATE '1995-06-01' AS l_receiptdate, \
                    'DELIVER IN PERSON' AS l_shipinstruct, \
                    'AIR' AS l_shipmode, 'bench' AS l_comment \
             FROM (SELECT o.o_orderkey FROM {lake}.orders o \
                   JOIN {lake}.customer c ON c.c_custkey = o.o_custkey \
                   WHERE c.c_mktsegment = 'BUILDING' \
                     AND o.o_orderdate < DATE '1995-03-15' \
                   LIMIT {rows}) o"
        ))
        .await?
        .collect()
        .await?;
    Ok(())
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
            let text_columns = query
                .columns
                .split(',')
                .map(|column| format!("{}::text", column.trim()))
                .collect::<Vec<_>>()
                .join(", ");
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
