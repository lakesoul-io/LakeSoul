# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Fresh explicit vector-index builds must publish ``vector_index_available``.

A table that declares a vector index starts with the planner fast path disabled
until the index is built.  The explicit Python drivers (``build_vector_index`` /
``build_partition_index`` / ``build_table_index``) must mark the index available
so every ``ORDER BY <distance> LIMIT k`` query can plan as an index scan.

The test is opt-in like ``test_s3_vector_search.py``: it is skipped unless
``LAKESOUL_S3_TEST=1``. By default it uses the local RustFS/MinIO endpoint,
bucket and credentials shared by the other S3 tests; override them with
``LAKESOUL_TEST_S3_ENDPOINT``, ``LAKESOUL_TEST_S3_BUCKET``,
``LAKESOUL_TEST_S3_ACCESS_KEY``, ``LAKESOUL_TEST_S3_SECRET_KEY`` and
``LAKESOUL_TEST_S3_REGION`` when needed.
"""

from __future__ import annotations

import os
import time
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog

ENDPOINT = os.environ.get("LAKESOUL_TEST_S3_ENDPOINT", "http://localhost:9000")
BUCKET = os.environ.get("LAKESOUL_TEST_S3_BUCKET", "lakesoul-test-bucket")
ACCESS = os.environ.get("LAKESOUL_TEST_S3_ACCESS_KEY", "rustfsadmin")
SECRET = os.environ.get("LAKESOUL_TEST_S3_SECRET_KEY", "rustfsadmin")
REGION = os.environ.get("LAKESOUL_TEST_S3_REGION", "us-east-1")
DIM = 16
ROWS = 2_000

pytestmark = pytest.mark.skipif(
    os.environ.get("LAKESOUL_S3_TEST") != "1",
    reason="set LAKESOUL_S3_TEST=1 to enable S3 tests",
)


def _catalog() -> LakeSoulCatalog:
    options = {
        "fs.s3a.endpoint": ENDPOINT,
        "fs.s3a.bucket": BUCKET,
        "fs.s3a.access.key": ACCESS,
        "fs.s3a.secret.key": SECRET,
        "fs.s3a.path.style.access": "true",
        "fs.s3a.region": REGION,
    }
    return LakeSoulCatalog.from_env(
        namespace="default",
        object_store_options=options,
        warehouse_prefix=f"s3://{BUCKET}",
    )


def _available(table) -> bool | None:
    return table.properties.get("vector_index_available")


def test_explicit_build_publishes_vector_index_available():
    cat = _catalog()
    name = f"pytest_vec_available_{uuid4().hex[:8]}"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field(
                "vec", pa.list_(pa.field("item", pa.float32()), DIM), nullable=False
            ),
        ]
    )
    rng = np.random.default_rng(3)
    vectors = rng.normal(size=(ROWS, DIM)).astype(np.float32)
    vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
    table = cat.create_table(
        name,
        path=f"s3://{BUCKET}/{name}",
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 8, "total_bits": 7, "metric": "IP"}
        ],
    )
    try:
        # A deferred declaration starts unavailable so the planner cannot push
        # down onto shards that have no commit yet.
        assert _available(table) is False, table.properties

        batch = pa.RecordBatch.from_arrays(
            [
                pa.array(range(ROWS), type=pa.int64()),
                pa.FixedSizeListArray.from_arrays(
                    pa.array(vectors.reshape(-1), type=pa.float32()), DIM
                ),
            ],
            schema=schema,
        )
        table.write_arrow(batch)
        result = table.build_vector_index(column="vec", nlist=8, total_bits=7)
        assert result["status"] == "ok"

        # Re-read the table so the test sees the persisted property, not the
        # handle that was loaded before the build.
        refreshed = cat.table(name, namespace="default")
        assert _available(refreshed) is True, refreshed.properties

        # The pushdown planner rule must now take the index fast path.
        query = vectors[0].tolist()
        literal = "ARRAY[" + ", ".join(f"{value:.7g}" for value in query) + "]"
        session = cat.session(
            object_store_options=cat.object_store_options,
            warehouse_prefix=f"s3://{BUCKET}",
        )
        plan = session.explain(
            f'SELECT id FROM "lakesoul"."default"."{name}" '
            f"ORDER BY inner_product(vec, {literal}) DESC LIMIT 5"
        )
        assert "LakeSoulVectorSearchExec" in plan, plan[:2000]
    finally:
        cat.drop_table(name, if_exists=True)
        # Leave the row accessible for the next run even if a drop cleanup lags.
        time.sleep(0.1)
