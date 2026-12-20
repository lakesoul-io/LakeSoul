-- TPC-H Q01 IVM variant.
-- Derived from rust/postgres-lakesoul/benchmark/workloads/tpch/queries/q01.sql.
-- Deviations: the final ORDER BY/LIMIT is applied at read time; computed
-- money expressions are cast to DECIMAL(18,2) so the IVM decimal
-- accumulator guard accepts them. TPC-H-derived, not an official result.
SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price,
    sum(CAST(l_extendedprice * (1 - l_discount) AS DECIMAL(18,2))) AS sum_disc_price,
    sum(CAST(l_extendedprice * (1 - l_discount) * (1 + l_tax) AS DECIMAL(18,2))) AS sum_charge,
    avg(l_quantity) AS avg_qty,
    avg(l_extendedprice) AS avg_price,
    avg(l_discount) AS avg_disc,
    count(*) AS count_order
FROM
    lineitem
WHERE
    l_shipdate <= CAST('1998-09-02' AS date)
GROUP BY
    l_returnflag,
    l_linestatus
