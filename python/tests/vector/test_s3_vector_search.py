# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""S3 end-to-end vector search (opt-in integration test).

Writes, indexes and searches a table on an S3-compatible store through the
catalog-level IO configuration.  It is skipped unless ``LAKESOUL_S3_TEST=1``.
By default it uses the local RustFS/MinIO endpoint, bucket and credentials
shared by the other S3 tests; override them with
``LAKESOUL_TEST_S3_ENDPOINT``, ``LAKESOUL_TEST_S3_BUCKET``,
``LAKESOUL_TEST_S3_ACCESS_KEY``, ``LAKESOUL_TEST_S3_SECRET_KEY`` and
``LAKESOUL_TEST_S3_REGION`` when needed::

    LAKESOUL_S3_TEST=1 pytest python/tests/vector/test_s3_vector_search.py

The regression it guards: ``LakeSoulCatalog.from_env(object_store_options=...,
warehouse_prefix=...)`` used to configure only writes.  The catalog's query
session registered just ``file://``, so the table was writable but every
``search``/``sql`` failed with an ``External error``.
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
ROWS = 300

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


def test_s3_catalog_search_uses_catalog_object_store():
    cat = _catalog()
    name = f"pytest_s3_{uuid4().hex[:8]}"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("payload", pa.string(), nullable=False),
            pa.field(
                "vec", pa.list_(pa.field("item", pa.float32()), DIM), nullable=False
            ),
        ]
    )
    rng = np.random.default_rng(7)
    vectors = rng.normal(size=(ROWS, DIM)).astype(np.float32)
    vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
    query = vectors[0]
    expected = set(np.argsort(-(vectors @ query))[:5].tolist())
    try:
        cat.drop_table(name, if_exists=True)
        table = cat.create_table(
            name,
            path=f"s3://{BUCKET}/{name}",
            schema=schema,
            primary_keys=["id"],
            vector_index=[
                {
                    "column": "vec",
                    "dim": DIM,
                    "nlist": 8,
                    "total_bits": 7,
                    "metric": "IP",
                }
            ],
        )
        table.write_arrow(
            pa.record_batch(
                [
                    pa.array(list(range(ROWS))),
                    pa.array([f"row{i}" for i in range(ROWS)]),
                    pa.array(vectors.tolist(), type=schema.field("vec").type),
                ],
                schema=schema,
            )
        )
        time.sleep(4)
        table.rebuild_vector_index()
        # Default catalog session: no per-call session/options are supplied, so
        # the catalog itself must have forwarded the S3 configuration.
        got = (
            table.search(query, column="vec", top_k=5, rerank="index", nprobe=8)
            .column("id")
            .to_pylist()
        )
        assert len(got) == 5
        assert len(set(got) & expected) >= 3
    finally:
        cat.drop_table(name, if_exists=True)


def test_s3_partitioned_search_projects_partition_columns():
    """The default projection of a partitioned table includes the partition
    column; the vector exec's payload pass must read it back from the file
    group instead of passing the file-only schema to the native reader."""
    cat = _catalog()
    name = f"pytest_s3p_{uuid4().hex[:8]}"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("grp", pa.string(), nullable=False),
            pa.field("payload", pa.string(), nullable=False),
            pa.field(
                "vec", pa.list_(pa.field("item", pa.float32()), DIM), nullable=False
            ),
        ]
    )
    rng = np.random.default_rng(11)
    vectors = rng.normal(size=(ROWS, DIM)).astype(np.float32)
    vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
    query = vectors[0]
    expected = set(np.argsort(-(vectors @ query))[:5].tolist())
    try:
        cat.drop_table(name, if_exists=True)
        table = cat.create_table(
            name,
            path=f"s3://{BUCKET}/{name}",
            schema=schema,
            primary_keys=["id"],
            partition_by=["grp"],
            vector_index=[
                {
                    "column": "vec",
                    "dim": DIM,
                    "nlist": 8,
                    "total_bits": 7,
                    "metric": "IP",
                }
            ],
        )
        table.write_arrow(
            pa.record_batch(
                [
                    pa.array(list(range(ROWS))),
                    pa.array([f"p{i % 2}" for i in range(ROWS)]),
                    pa.array([f"row{i}" for i in range(ROWS)]),
                    pa.array(vectors.tolist(), type=schema.field("vec").type),
                ],
                schema=schema,
            )
        )
        time.sleep(4)
        table.rebuild_vector_index()
        got = table.search(query, column="vec", top_k=5, rerank="index", nprobe=8)
        assert "grp" in got.column_names
        assert got.num_rows == 5
        assert all(
            part == f"p{int(i) % 2}"
            for i, part in zip(
                got.column("id").to_pylist(), got.column("grp").to_pylist()
            )
        )
        assert len(set(got.column("id").to_pylist()) & expected) >= 3
    finally:
        cat.drop_table(name, if_exists=True)
