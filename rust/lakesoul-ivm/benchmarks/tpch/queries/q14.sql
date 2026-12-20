-- TPC-H Q14 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q14.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time; computed
-- money expressions are cast to DECIMAL(18,2) so the IVM decimal
-- accumulator guard accepts them. TPC-H-derived, not an official result.
SELECT
    100.00 * sum(
        CASE WHEN p_type LIKE 'PROMO%' THEN
            CAST(l_extendedprice * (1 - l_discount) AS DECIMAL(18,2))
        ELSE
            0
        END) / sum(CAST(l_extendedprice * (1 - l_discount) AS DECIMAL(18,2))) AS promo_revenue
FROM
    lineitem,
    part
WHERE
    l_partkey = p_partkey
    AND l_shipdate >= date '1995-09-01'
    AND l_shipdate < CAST('1995-10-01' AS date)
