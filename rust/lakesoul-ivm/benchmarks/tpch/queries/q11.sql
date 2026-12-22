-- TPC-H Q11 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q11.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time. TPC-H-derived, not an official result.
SELECT
    ps_partkey,
    sum(ps_supplycost * ps_availqty) AS value
FROM
    partsupp,
    supplier,
    nation
WHERE
    ps_suppkey = s_suppkey
    AND s_nationkey = n_nationkey
    AND n_name = 'GERMANY'
GROUP BY
    ps_partkey
HAVING
    sum(ps_supplycost * ps_availqty) > (
        SELECT
            sum(ps_supplycost * ps_availqty) * (0.0001 / {{SF}})
        FROM
            partsupp,
            supplier,
            nation
        WHERE
            ps_suppkey = s_suppkey
            AND s_nationkey = n_nationkey
            AND n_name = 'GERMANY')
