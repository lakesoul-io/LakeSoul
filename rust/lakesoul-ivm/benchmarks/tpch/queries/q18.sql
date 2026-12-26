-- TPC-H Q18 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q18.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time. TPC-H-derived, not an official result.
SELECT
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice,
    sum(l_quantity)
FROM
    customer,
    orders,
    lineitem
WHERE
    o_orderkey IN (
        SELECT
            l_orderkey
        FROM
            lineitem
        GROUP BY
            l_orderkey
        HAVING
            sum(l_quantity) > 300)
    AND c_custkey = o_custkey
    AND o_orderkey = l_orderkey
GROUP BY
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice
