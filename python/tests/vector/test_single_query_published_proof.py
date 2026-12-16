# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Explicit Python vector builds must publish the verified source proof.

Both the full-table rebuild entry point and the per-shard incremental/partition
builders publish an ``index_source_snapshot`` row, so a single-query
``rerank="index"`` call is served from the verified index-only path instead of
falling back to an exact MOR scan.  These tests cover full-table rebuild,
incremental ``build_vector_index`` (including proof-only refreshes of untouched
shards), a partition-scoped rebuild, and CDC tables with tombstones.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from typing import Any

import numpy as np
import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog

DIM = 8
N = 1024


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        ),
        pg_username=os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"),
        pg_password=os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test"),
    )


def _table(ids: np.ndarray, vectors: np.ndarray) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(np.asarray(ids, dtype=np.int64), type=pa.int64()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(
                    np.asarray(vectors, dtype=np.float32).reshape(-1),
                    type=pa.float32(),
                ),
                DIM,
            ),
        }
    )


def _pg_url() -> str:
    return (
        os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        )
        .replace("jdbc:postgresql://", "postgresql://")
        .replace("?stringtype=unspecified", "")
    )


def _published_proof_count(name: str, partition_desc: str | None = None) -> int | None:
    """Count source proofs through psql; skip only when psql is unavailable.

    The Python CI image installs postgresql-client, so this assertion always
    runs there and catches builds that only publish legacy coverage commits.
    """
    psql = shutil.which("psql")
    if psql is None:
        return None
    env = os.environ.copy()
    env.setdefault(
        "PGPASSWORD", os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test")
    )
    env.setdefault("PGUSER", os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"))
    where = f"ti.table_name = '{name}'"
    if partition_desc is not None:
        where += f" and proof.partition_desc = '{partition_desc}'"
    result = subprocess.run(
        [
            psql,
            _pg_url(),
            "-X",
            "-A",
            "-t",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "select count(*) from index_source_snapshot proof "
            "join table_info ti on ti.table_id = proof.table_id "
            f"where {where}",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    return int(result.stdout.strip())


def _verified_index_only_plan(
    catalog: LakeSoulCatalog, table: Any, query: list[float]
) -> str:
    """Return an EXPLAIN ANALYZE plan string for a single-query index search."""
    session = catalog.session(reuse=False)
    session.set_vector_search(rerank="index", nprobe=4, exact_overfetch=1)
    previous = os.environ.get("LAKESOUL_VECTOR_DIAGNOSTICS")
    os.environ["LAKESOUL_VECTOR_DIAGNOSTICS"] = "1"
    try:
        sql, _, _ = table._vector_search_sql(
            query, top_k=10, metric="L2", columns=["id"]
        )
        return "\n".join(
            str(row["plan"])
            for row in session.sql("EXPLAIN ANALYZE " + sql).to_pylist()
        )
    finally:
        if previous is None:
            os.environ.pop("LAKESOUL_VECTOR_DIAGNOSTICS", None)
        else:
            os.environ["LAKESOUL_VECTOR_DIAGNOSTICS"] = previous


def _assert_verified_index_only(
    catalog: LakeSoulCatalog, table: Any, query: list[float]
) -> None:
    plan = _verified_index_only_plan(catalog, table, query)
    assert "verified_source_index_only=1" in plan, plan[-2000:]
    assert "verified_source_mor_fallback" not in plan, plan[-2000:]


def test_rebuild_publishes_source_proof_and_single_search_uses_index() -> None:
    catalog = _catalog()
    name = "py_single_query_published_proof"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(23)
    vectors = rng.normal(size=(N, DIM)).astype(np.float32)
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=_table(np.arange(N), vectors).schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        vector_index=[
            {
                "column": "vec",
                "dim": DIM,
                "nlist": 8,
                "total_bits": 7,
                "metric": "L2",
            }
        ],
    )
    try:
        table.write_arrow(_table(np.arange(N), vectors), format="parquet")
        table.rebuild_vector_index()

        proofs = _published_proof_count(name)
        if proofs is None:
            pytest.skip("psql is required to verify the published source proof")
        assert proofs > 0, "explicit rebuild must publish a source proof"

        session = catalog.session(reuse=False)
        session.set_vector_search(rerank="index", nprobe=4, exact_overfetch=1)
        query = vectors[0].tolist()
        single = table.search(
            query, top_k=10, rerank="index", nprobe=4, columns=["id"], session=session
        )
        batch = table.search_batch(
            [query], top_k=10, rerank="index", nprobe=4, session=session
        )
        assert single.column("id").to_pylist() == batch.ids[0]

        # With the proof accepted the exec reports the verified index-only path
        # rather than the MOR fallback.
        os.environ["LAKESOUL_VECTOR_DIAGNOSTICS"] = "1"
        sql, _, _ = table._vector_search_sql(
            query, top_k=10, metric="L2", columns=["id"]
        )
        plan = "\n".join(
            str(row["plan"])
            for row in session.sql("EXPLAIN ANALYZE " + sql).to_pylist()
        )
        assert "verified_source_index_only=1" in plan
        assert "verified_source_mor_fallback" not in plan
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_single_search_keeps_sql_fallbacks() -> None:
    """Filter / payload / pinned-style requests must keep the SQL semantics."""
    catalog = _catalog()
    name = "py_single_query_fallbacks"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(29)
    vectors = rng.normal(size=(N, DIM)).astype(np.float32)
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=_table(np.arange(N), vectors).schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 8, "total_bits": 7, "metric": "L2"}
        ],
    )
    try:
        table.write_arrow(_table(np.arange(N), vectors), format="parquet")
        table.rebuild_vector_index()
        session = catalog.session(reuse=False)
        session.set_vector_search(rerank="index", nprobe=4, exact_overfetch=1)
        query = vectors[0].tolist()

        filtered = table.search(
            query,
            top_k=10,
            rerank="index",
            nprobe=4,
            columns=["id"],
            filter="id >= 0",
            session=session,
        )
        assert filtered.num_rows == 10
        assert all(int(value) >= 0 for value in filtered.column("id").to_pylist())

        payload = table.search(
            query, top_k=5, rerank="index", nprobe=4, session=session
        )
        assert payload.column_names == ["id"]
        assert payload.num_rows == 5
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def _vector_table(ids: np.ndarray, vectors: np.ndarray) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(np.asarray(ids, dtype=np.int64), type=pa.int64()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(
                    np.asarray(vectors, dtype=np.float32).reshape(-1),
                    type=pa.float32(),
                ),
                DIM,
            ),
        }
    )


def test_incremental_build_publishes_source_proof_and_single_search_uses_index() -> (
    None
):
    catalog = _catalog()
    name = "py_incremental_build_published_proof"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(31)
    count = 256
    vectors = rng.normal(size=(count, DIM)).astype(np.float32)
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=_vector_table(np.arange(count), vectors).schema,
        primary_keys=["id"],
        hash_bucket_num=4,
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 8, "total_bits": 7, "metric": "L2"}
        ],
    )
    try:
        table.write_arrow(_vector_table(np.arange(count), vectors), format="parquet")
        table.build_vector_index(column="vec")
        first_proofs = _published_proof_count(name)
        if first_proofs is None:
            pytest.skip("psql is required to verify the published source proof")
        assert first_proofs > 0, "incremental build must publish a source proof"
        _assert_verified_index_only(catalog, table, vectors[0].tolist())
        epoch_first = catalog.table(name, namespace="default").properties.get(
            "vector_index_epoch"
        )

        # One row changes in one bucket. Untouched shards must refresh their
        # proof against the advanced partition snapshot instead of staying
        # stale, otherwise the whole-table verified index-only path falls back.
        updated = np.array([int(rng.integers(0, count))])
        updated_vectors = rng.normal(size=(1, DIM)).astype(np.float32)
        table.write_arrow(_vector_table(updated, updated_vectors), format="parquet")
        table.build_vector_index(column="vec")
        second_proofs = _published_proof_count(name)
        assert second_proofs > first_proofs, (
            "delta and untouched-shard proof refreshes must both publish proofs"
        )
        epoch_second = catalog.table(name, namespace="default").properties.get(
            "vector_index_epoch"
        )
        assert epoch_second == epoch_first, (
            "availability publication must not bump the epoch after proofs were captured"
        )
        _assert_verified_index_only(catalog, table, updated_vectors[0].tolist())
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_partition_scoped_rebuild_publishes_source_proof() -> None:
    catalog = _catalog()
    name = "py_partition_rebuild_published_proof"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(37)
    count = 128
    days = ("2026-01-01", "2026-01-02")
    day_values = [days[index % len(days)] for index in range(count)]
    vectors = rng.normal(size=(count, DIM)).astype(np.float32)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("dt", pa.string(), nullable=False),
            pa.field("vec", pa.list_(pa.field("item", pa.float32())), nullable=False),
        ]
    )
    data = pa.table(
        {
            "id": pa.array(range(count), type=pa.int64()),
            "dt": pa.array(day_values),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(vectors.reshape(-1), type=pa.float32()), DIM
            ),
        },
        schema=schema,
    )
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=schema,
        primary_keys=["id"],
        partition_by=["dt"],
        hash_bucket_num=1,
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 4, "total_bits": 7, "metric": "L2"}
        ],
    )
    try:
        table.write_arrow(data, format="parquet")
        table.build_vector_index(column="vec")
        if _published_proof_count(name) is None:
            pytest.skip("psql is required to verify the published source proof")
        first_partition = f"dt={days[0]}"
        second_partition = f"dt={days[1]}"
        first_counts = {
            "first": _published_proof_count(name, first_partition),
            "second": _published_proof_count(name, second_partition),
        }
        assert first_counts["first"], first_counts
        assert first_counts["second"], first_counts
        epoch_before = catalog.table(name, namespace="default").properties.get(
            "vector_index_epoch"
        )

        table.rebuild_vector_index(column="vec", partition_desc=first_partition)
        rebuilt_counts = {
            "first": _published_proof_count(name, first_partition),
            "second": _published_proof_count(name, second_partition),
        }
        assert rebuilt_counts["first"] > first_counts["first"], rebuilt_counts
        assert rebuilt_counts["second"] == first_counts["second"], (
            "rebuilding one partition must not rewrite the other partition's proof",
            rebuilt_counts,
        )
        epoch_after = catalog.table(name, namespace="default").properties.get(
            "vector_index_epoch"
        )
        assert epoch_after == epoch_before, (
            "partition-scoped rebuild should publish a proof without bumping the epoch"
        )
        session = catalog.session(reuse=False)
        session.set_vector_search(rerank="index", nprobe=4, exact_overfetch=1)
        rows = table.search(
            vectors[1].tolist(), top_k=5, rerank="index", session=session
        )
        assert rows.num_rows == 5
        assert set(rows.column("dt").to_pylist()) <= set(days)
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_incremental_cdc_build_publishes_cdc_complete_proof() -> None:
    """CDC tombstones, updates and reinserts publish a CDC-aware proof."""
    catalog = _catalog()
    name = "py_cdc_incremental_published_proof"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(41)
    count = 64
    vectors = rng.normal(size=(count, DIM)).astype(np.float32)

    def cdc_table(ids: np.ndarray, values: np.ndarray, ops: list[str]) -> pa.Table:
        return pa.table(
            {
                "id": pa.array(np.asarray(ids, dtype=np.int64), type=pa.int64()),
                "vec": pa.FixedSizeListArray.from_arrays(
                    pa.array(
                        np.asarray(values, dtype=np.float32).reshape(-1),
                        type=pa.float32(),
                    ),
                    DIM,
                ),
                "op": pa.array(ops),
            }
        )

    schema = cdc_table(np.arange(count), vectors, ["insert"] * count).schema
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=1,
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 4, "total_bits": 7, "metric": "L2"}
        ],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        table.write_arrow(
            cdc_table(np.arange(count), vectors, ["insert"] * count),
            format="parquet",
        )
        table.build_vector_index(column="vec")
        first_proofs = _published_proof_count(name)
        if first_proofs is None:
            pytest.skip("psql is required to verify the published source proof")
        assert first_proofs > 0, "CDC build must publish a source proof"
        _assert_verified_index_only(catalog, table, [0.0] * DIM)

        # Move id 63 to the query point, delete id 0 and reinsert id 1.
        table.write_arrow(
            cdc_table(np.array([63]), np.zeros((1, DIM), dtype=np.float32), ["update"]),
            format="parquet",
        )
        table.write_arrow(
            cdc_table(np.array([0]), vectors[0:1], ["delete"]),
            format="parquet",
        )
        table.write_arrow(
            cdc_table(
                np.array([1]),
                np.full((1, DIM), 0.1, dtype=np.float32),
                ["insert"],
            ),
            format="parquet",
        )
        table.build_vector_index(column="vec")
        second_proofs = _published_proof_count(name)
        assert second_proofs > first_proofs, (
            "CDC delta publication must add a proof for the new snapshot"
        )
        _assert_verified_index_only(catalog, table, [0.0] * DIM)

        session = catalog.session(reuse=False)
        nearest = table.search([0.0] * DIM, top_k=5, rerank="index", session=session)
        assert nearest.column("id").to_pylist()[0] == 63
        # The exact-rerank path must apply the same CDC visibility rules.
        exact = table.search([0.0] * DIM, top_k=5, rerank="exact", session=session)
        exact_ids = exact.column("id").to_pylist()
        assert exact_ids[0] == 63
        assert 0 not in exact_ids, (
            "deleted CDC row must not be returned by exact search"
        )
        live_count = session.sql(
            f'SELECT count(*) AS cnt FROM "lakesoul".default.{name}'
        ).to_pylist()
        assert live_count == [{"cnt": count - 1}]
        rows = session.sql(
            f'SELECT id FROM "lakesoul".default.{name} WHERE id IN (0, 1)'
        ).to_pylist()
        assert rows == [{"id": 1}]

        # CDC tables use the native snapshot batch in both modes when the
        # source proof attests CDC visibility completeness. Three queries with
        # batch_size=2 exercise more than one window.
        queries = [
            [0.0] * DIM,
            [1.0] + [0.0] * (DIM - 1),
            [0.0, 1.0] + [0.0] * (DIM - 2),
        ]
        for exact in (False, True):
            native = session.batch_search(
                name,
                queries,
                column="vec",
                top_k=5,
                nprobe=4,
                batch_size=2,
                exact=exact,
                exact_overfetch=10,
                metric="L2",
            )
            assert len(native.ids) == len(queries)
            assert native.ids[0][0] == 63
            assert all(0 not in ids for ids in native.ids), (
                f"deleted CDC row must not appear in native "
                f"{'exact' if exact else 'index'} batch results: {native.ids}"
            )

        for rerank in ("index", "exact"):
            batch = table.search_batch(
                queries,
                top_k=5,
                rerank=rerank,
                batch_size=2,
                session=session,
            )
            assert len(batch.ids) == len(queries)
            assert batch.ids[0][0] == 63
            assert all(0 not in ids for ids in batch.ids), (
                f"deleted CDC row must not appear in {rerank} batch results"
            )

            # The SQL table function used by DataFusion and pgwire goes through
            # VectorBatchSearchExec, which has no SQL fallback: success here
            # proves the native CDC batch path itself.
            queries_json = json.dumps(queries)
            rows = session.sql(
                "SELECT query_id, rank, id FROM lakesoul_vector_search_batch("
                f"'lakesoul.default.{name}', 'vec', '{queries_json}', "
                f"5, 4, 'L2', '{rerank}'"
                ") ORDER BY query_id, rank"
            ).to_pylist()
            assert len(rows) == len(queries) * 5
            assert rows[0]["id"] == 63
            assert all(row["id"] != 0 for row in rows), (
                f"deleted CDC row must not appear in SQL {rerank} batch results: {rows}"
            )
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_partitioned_cdc_batch_covers_pure_delete_partition() -> None:
    """A delete-only CDC file must stay in the shard's published coverage."""
    catalog = _catalog()
    name = "py_cdc_partition_batch_proof"
    path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(43)
    count = 64
    dim = 8
    vectors = rng.normal(size=(count, dim)).astype(np.float32)
    days = ["2026-01-01", "2026-01-02"]
    day_values = [days[index % len(days)] for index in range(count)]

    def cdc_table(
        ids: np.ndarray, values: np.ndarray, ops: list[str], dts: list[str]
    ) -> pa.Table:
        return pa.table(
            {
                "id": pa.array(np.asarray(ids, dtype=np.int64), type=pa.int64()),
                "dt": pa.array(dts),
                "vec": pa.FixedSizeListArray.from_arrays(
                    pa.array(
                        np.asarray(values, dtype=np.float32).reshape(-1),
                        type=pa.float32(),
                    ),
                    dim,
                ),
                "op": pa.array(ops),
            }
        )

    schema = cdc_table(np.arange(count), vectors, ["insert"] * count, day_values).schema
    table = catalog.create_table(
        name,
        path=f"file://{path}",
        schema=schema,
        primary_keys=["id"],
        partition_by=["dt"],
        hash_bucket_num=1,
        vector_index=[
            {"column": "vec", "dim": dim, "nlist": 4, "total_bits": 7, "metric": "L2"}
        ],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        table.write_arrow(
            cdc_table(np.arange(count), vectors, ["insert"] * count, day_values),
            format="parquet",
        )
        table.build_vector_index(column="vec")
        # id 63 (dt=2026-01-02) moves to the query point; id 0 (dt=2026-01-01)
        # is deleted and id 1 is reinserted.  The delete-only partition has no
        # new vector segment; its file must still be covered by the index proof.
        table.write_arrow(
            cdc_table(
                np.array([63]),
                np.zeros((1, dim), dtype=np.float32),
                ["update"],
                [day_values[63]],
            ),
            format="parquet",
        )
        table.write_arrow(
            cdc_table(
                np.array([0]),
                vectors[0:1],
                ["delete"],
                [day_values[0]],
            ),
            format="parquet",
        )
        table.write_arrow(
            cdc_table(
                np.array([1]),
                np.full((1, dim), 0.1, dtype=np.float32),
                ["insert"],
                [day_values[1]],
            ),
            format="parquet",
        )
        table.build_vector_index(column="vec")

        session = catalog.session(reuse=False)
        queries = [[0.0] * dim, [1.0] + [0.0] * (dim - 1)]
        for exact in (False, True):
            native = session.batch_search(
                name,
                queries,
                column="vec",
                top_k=5,
                nprobe=4,
                batch_size=2,
                exact=exact,
                exact_overfetch=10,
                metric="L2",
            )
            assert native.ids[0][0] == 63, native.ids
            assert all(0 not in ids for ids in native.ids), native.ids

        queries_json = json.dumps(queries)
        for rerank in ("index", "exact"):
            rows = session.sql(
                "SELECT query_id, rank, id FROM lakesoul_vector_search_batch("
                f"'lakesoul.default.{name}', 'vec', '{queries_json}', "
                f"5, 4, 'L2', '{rerank}'"
                ") ORDER BY query_id, rank"
            ).to_pylist()
            assert len(rows) == len(queries) * 5
            assert rows[0]["id"] == 63
            assert all(row["id"] != 0 for row in rows), rows
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)
