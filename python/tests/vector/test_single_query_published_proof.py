# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""An explicit rebuild must publish the verified source proof.

The per-shard Python builders use a legacy coverage-only commit.  A
deferred/balanced table rebuilt through them has no ``index_source_snapshot``
row, so the planner rejects the unknown proof and a single-query
``rerank="index"`` call falls back to an exact full scan (slow and different
from the native batch entry).  The rebuild path must publish the proof and the
single query must then serve from the index keys.
"""

from __future__ import annotations

import os
import shutil
import subprocess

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


def _published_proof_count(name: str) -> int | None:
    """Count source proofs through psql; skip only when psql is unavailable.

    The Python CI image installs postgresql-client, so this assertion always
    runs there and catches rebuilds that only publish legacy coverage commits.
    """
    psql = shutil.which("psql")
    if psql is None:
        return None
    env = os.environ.copy()
    env.setdefault(
        "PGPASSWORD", os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test")
    )
    env.setdefault("PGUSER", os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"))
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
            f"where ti.table_name = '{name}'",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    return int(result.stdout.strip())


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
