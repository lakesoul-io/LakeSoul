-- TPC-H Q04 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q04.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time; computed
-- money expressions are cast to DECIMAL(18,2) so the IVM decimal
-- accumulator guard accepts them. TPC-H-derived, not an official result.
SELECT
    o_orderpriority,
    count(*) AS order_count
FROM
    orders
WHERE
    o_orderdate >= CAST('1993-07-01' AS date)
    AND o_orderdate < CAST('1993-10-01' AS date)
    AND EXISTS (
        SELECT
            *
        FROM
            lineitem
        WHERE
            l_orderkey = o_orderkey
            AND l_commitdate < l_receiptdate)
GROUP BY
    o_orderpriority
