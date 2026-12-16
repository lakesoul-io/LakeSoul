# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Vector maintenance is deferred-only and automatic by default.

A table created with ``vector_index=`` starts with the index unavailable and
never builds it inside the write call; the unified background worker (or an
explicit build) publishes it.  The legacy vector policy properties are rejected
at creation time.
"""

from __future__ import annotations

import glob
import os
import shutil

import numpy as np
import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog

DIM = 8
N = 32


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        ),
        pg_username=os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"),
        pg_password=os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test"),
    )


def _batch() -> pa.Table:
    vectors = np.random.default_rng(3).normal(size=(N, DIM)).astype(np.float32)
    return pa.table(
        {
            "id": pa.array(np.arange(N), type=pa.int64()),
            "vec": pa.FixedSizeListArray.from_arrays(
                pa.array(vectors.reshape(-1), type=pa.float32()), DIM
            ),
        }
    )


def _vector_index_files(path: str) -> list[str]:
    return glob.glob(f"{path}/_vector_index/vec/**/*.seg", recursive=True)


def test_create_table_defaults_to_deferred_only(tmp_path) -> None:
    catalog = _catalog()
    name = "vec_deferred_default"
    path = str(tmp_path / name)
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(path, ignore_errors=True)
    try:
        table = catalog.create_table(
            name,
            path=f"file://{path}",
            schema=_batch().schema,
            primary_keys=["id"],
            hash_bucket_num=2,
            vector_index=[{"column": "vec", "dim": DIM, "nlist": 4, "total_bits": 7}],
        )
        properties = table.properties
        assert properties.get("vector_index_maintenance") is None
        assert properties.get("vector_maintenance_mode") is None
        assert properties.get("vector_maintenance") is None
        assert properties.get("index_maintenance") is None
        assert properties.get("vector_index_available") is False

        # The write commits data only; no index objects are produced.
        table.write_arrow(_batch())
        assert _vector_index_files(path) == []

        # The explicit one-shot build still publishes the index for this
        # version (the table object's cached properties are not refreshed).
        table.build_vector_index(column="vec")
        assert _vector_index_files(path)
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_create_table_rejects_inline_maintenance(tmp_path) -> None:
    catalog = _catalog()
    name = "vec_inline_rejected"
    path = str(tmp_path / name)
    try:
        with pytest.raises(ValueError, match="was removed"):
            catalog.create_table(
                name,
                path=f"file://{path}",
                schema=_batch().schema,
                primary_keys=["id"],
                properties={"vector_index_maintenance": "unsupported"},
                vector_index=[
                    {"column": "vec", "dim": DIM, "nlist": 4, "total_bits": 7}
                ],
            )
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)
