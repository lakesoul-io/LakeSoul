# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Explicit rebuilds must rank newer data files above older versions.

The LakeSoul vector builder assigns a source rank to every data file in the
order it receives them, and the reader keeps the highest-rank version of a
primary key.  The explicit build/rebuild path (``build_vector_index``) rebuilds
a shard from its active file list once the delta/base drift crosses
``max_delta_ratio``; if it re-sorts that list before rebuilding, the ranks no
longer follow commit order, so stale vectors can beat the current ones and
recall drops with every rebuild.  Regression for the ordering fix in
``lakesoul._lib.vector``.  Writes are deferred-only, so each round publishes
the index explicitly.

Requires a live PostgreSQL metadata store; the local file:// store keeps the
test self-contained.
"""

from __future__ import annotations

import os
import shutil

import numpy as np
import pyarrow as pa

from lakesoul import LakeSoulCatalog

DIM = 8
N = 512
ROUNDS = 4
UPDATES = 24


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


def test_inline_rebuild_keeps_commit_order() -> None:
    catalog = _catalog()
    table_name = "py_inline_rebuild_order"
    table_path = f"/tmp/lakesoul_test/{table_name}"
    try:
        catalog.drop_table(table_name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    rng = np.random.default_rng(17)
    vectors = rng.normal(size=(N, DIM)).astype(np.float32)
    table = catalog.create_table(
        table_name,
        path=f"file://{table_path}",
        schema=_batch(np.arange(N), vectors).schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        vector_index=[
            {
                "column": "vec",
                "dim": DIM,
                "nlist": 8,
                "total_bits": 7,
                "metric": "L2",
                "rebuild_mode": "auto",
                # Any delta crosses the ratio, so every inline write rebuilds
                # the shard from its complete active file list.
                "max_delta_ratio": 1e-6,
            }
        ],
    )
    session = catalog.session(vector_search={"nprobe": 8, "rerank": "index"})
    try:
        table.write_arrow(_batch(np.arange(N), vectors))
        table.build_vector_index(column="vec")
        for round_index in range(ROUNDS):
            updated = rng.choice(N, size=UPDATES, replace=False)
            new_vectors = rng.normal(size=(UPDATES, DIM)).astype(np.float32)
            vectors[updated] = new_vectors
            table.write_arrow(_batch(updated, new_vectors))
            table.build_vector_index(column="vec")
            hits = [
                int(
                    table.search(
                        new_vectors[row].tolist(),
                        top_k=1,
                        rerank="index",
                        session=session,
                    )
                    .column("id")[0]
                    .as_py()
                )
                for row in range(UPDATES)
            ]
            assert hits == updated.tolist(), (
                f"round {round_index + 1}: stale versions won the rebuild; "
                f"hits={hits} updated={updated.tolist()}"
            )
    finally:
        try:
            catalog.drop_table(table_name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)
