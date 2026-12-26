-- TPC-H Q17 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q17.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time. TPC-H-derived, not an official result.
SELECT
    sum(l_extendedprice) / 7.0 AS avg_yearly
FROM
    lineitem,
    part
WHERE
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container = 'MED BOX'
    AND l_quantity < (
        SELECT
            0.2 * avg(l_quantity)
        FROM
            lineitem
        WHERE
            l_partkey = p_partkey)
