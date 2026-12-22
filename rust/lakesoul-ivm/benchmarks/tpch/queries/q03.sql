-- TPC-H Q03 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q03.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time; computed
-- money expressions are cast to DECIMAL(18,2) so the IVM decimal
-- accumulator guard accepts them. TPC-H-derived, not an official result.
SELECT
    l_orderkey,
    sum(CAST(l_extendedprice * (1 - l_discount) AS DECIMAL(18,2))) AS revenue,
    o_orderdate,
    o_shippriority
FROM
    customer,
    orders,
    lineitem
WHERE
    c_mktsegment = 'BUILDING'
    AND c_custkey = o_custkey
    AND l_orderkey = o_orderkey
    AND o_orderdate < CAST('1995-03-15' AS date)
    AND l_shipdate > CAST('1995-03-15' AS date)
GROUP BY
    l_orderkey,
    o_orderdate,
    o_shippriority
