# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Object-store accounting for vector index publication.

The existing ``LAKESOUL_VECTOR_IO_ACCOUNT`` switch makes the monitored store
wrapper count uploaded bytes.  The Python vector bindings now create monitored
stores and expose the process-local counters, which is what the strict
writer-byte write-amplification measurements use: ``put_bytes`` around one
write is the number of index bytes actually published (segments, selector,
mutation sidecar), independent of data files.
"""

from __future__ import annotations

import os
import shutil

import numpy as np
import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog, _lib

DIM = 8
N = 128


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        ),
        pg_username=os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"),
        pg_password=os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test"),
    )


def _batch(ids: np.ndarray, vectors: np.ndarray) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(np.asarray(ids, dtype=np.int64), type=pa.int64()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(
                    np.asarray(vectors, dtype=np.float32).reshape(-1), type=pa.float32()
                ),
                DIM,
            ),
        }
    )


def test_io_counters_shape() -> None:
    counters = _lib.vector.vector_io_counters()
    for key in (
        "puts",
        "put_bytes",
        "gets",
        "get_bytes",
        "accounting_enabled",
    ):
        assert key in counters, (key, counters)
    assert counters["puts"] >= 0
    assert counters["put_bytes"] >= 0


def test_index_publication_uploads_are_accounted() -> None:
    if not _lib.vector.vector_io_counters()["accounting_enabled"]:
        pytest.skip("set LAKESOUL_VECTOR_IO_ACCOUNT=1 to assert upload accounting")
    catalog = _catalog()
    table_name = "py_vector_io_accounting"
    table_path = f"/tmp/lakesoul_test/{table_name}"
    try:
        catalog.drop_table(table_name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    rng = np.random.default_rng(23)
    vectors = rng.normal(size=(N, DIM)).astype(np.float32)
    try:
        table = catalog.create_table(
            table_name,
            path=f"file://{table_path}",
            schema=_batch(np.arange(N), vectors).schema,
            primary_keys=["id"],
            hash_bucket_num=1,
            vector_index=[
                {
                    "column": "vec",
                    "dim": DIM,
                    "nlist": 4,
                    "total_bits": 7,
                    "metric": "L2",
                }
            ],
        )
        before = _lib.vector.vector_io_counters()
        table.write_arrow(_batch(np.arange(N), vectors))
        after = _lib.vector.vector_io_counters()
        assert after["puts"] > before["puts"], (before, after)
        assert after["put_bytes"] > before["put_bytes"], (before, after)
        # A non-trivial index publication is at least the vector payload width.
        assert after["put_bytes"] - before["put_bytes"] >= N * DIM * 4
    finally:
        try:
            catalog.drop_table(table_name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)
