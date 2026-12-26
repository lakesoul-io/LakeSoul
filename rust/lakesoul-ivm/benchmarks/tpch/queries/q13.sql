-- TPC-H Q13 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q13.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time. TPC-H-derived, not an official result.
SELECT
    c_count,
    count(*) AS custdist
FROM (
    SELECT
        c_custkey,
        count(o_orderkey)
    FROM
        customer
    LEFT OUTER JOIN orders ON c_custkey = o_custkey
    AND o_comment NOT LIKE '%special%requests%'
GROUP BY
    c_custkey) AS c_orders (c_custkey,
        c_count)
GROUP BY
    c_count
