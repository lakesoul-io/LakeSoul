# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
# SPDX-License-Identifier: Apache-2.0

"""CDC tables: BM25 search over the visible snapshot and index-only fast path.

CDC writes can update or delete rows across several data files. The text
index must be built from the merge-on-read CDC-visible rows (delete
tombstones filtered) as a single split covering every active file; that
split is the exact-cover proof used by the index-only fast path.
"""

from __future__ import annotations

import os
import shutil

import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog

NAMESPACE = "default"


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        ),
        pg_username="lakesoul_test",
        pg_password="lakesoul_test",
        namespace=NAMESPACE,
    )


def _schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("body", pa.string(), False),
            pa.field("op", pa.string(), False),
        ]
    )


def _batch(rows: list[tuple[int, str, str]]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.uint64()),
            "body": pa.array([row[1] for row in rows], type=pa.string()),
            "op": pa.array([row[2] for row in rows], type=pa.string()),
        },
        schema=_schema(),
    )


def _ordered_scan(table: object, query: str, limit: int = 10):
    return table.scan(columns=("id",)).options(
        reader_options={
            "text_search_query": query,
            "text_search_order_by": "true",
            "text_search_limit": str(limit),
        }
    )


def _ordered_ids(table: object, query: str, limit: int = 10) -> list[int]:
    table_result = _ordered_scan(table, query, limit).to_arrow_table()
    return [int(value) for value in table_result.column("id").to_pylist()]


def _sql_ids(table: object, query: str, limit: int = 10) -> list[int]:
    literal = "'" + query.replace("'", "''") + "'"
    sql = (
        f'SELECT id FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    session = table.catalog.session(reuse=False)
    return [int(value) for value in session.sql(sql).column("id").to_pylist()]


def _assert_fast_path_used(capfd: pytest.CaptureFixture[str], query_call) -> None:
    capfd.readouterr()
    query_call()
    captured = capfd.readouterr()
    assert "text_index_only" in captured.err, (
        "expected the exact-cover index-only fast path; stderr was:\n" + captured.err
    )


def test_cdc_text_search_uses_visible_rows_and_fast_path(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    catalog = _catalog()
    name = "text_cdc_visible_fast_path"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    table = catalog.create_table(
        name,
        path=f"file://{table_path}",
        schema=_schema(),
        primary_keys=["id"],
        hash_bucket_num=1,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        table.write_arrow(
            _batch([(1, "apple pie", "insert"), (2, "banana bread", "insert")]),
            format="parquet",
        )
        assert _ordered_ids(table, "apple") == [1]
        assert _ordered_ids(table, "banana") == [2]

        # Update row 1, delete row 2 (the tombstone carries the old body) and
        # insert row 3 in separate writes. Each write creates its own file.
        table.write_arrow(_batch([(1, "cherry tart", "update")]), format="parquet")
        table.write_arrow(_batch([(2, "banana bread", "delete")]), format="parquet")
        table.write_arrow(
            _batch([(3, "apple banana bread", "insert")]), format="parquet"
        )

        files, _ = table.catalog._client.get_data_files_and_pks_by_table_name(
            table.name, namespace=table.namespace
        )
        assert len(files) >= 4, f"expected multiple CDC active files, got {files}"

        # Only visible rows match: deleted/old versions are gone, updated text
        # matches the new terms, and the inserted row is present.
        assert _ordered_ids(table, "apple") == [3]
        assert _ordered_ids(table, "cherry") == [1]
        assert _ordered_ids(table, "banana") == [3]
        assert _ordered_ids(table, "pie") == []
        assert _sql_ids(table, "apple") == [3]
        assert _sql_ids(table, "cherry") == [1]
        assert _sql_ids(table, "banana") == [3]
        assert _sql_ids(table, "pie") == []

        # The exact-cover proof must drive the native index-only fast path for
        # both Python ordered scan and DataFusion SQL across the four files.
        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "apple"))
        _assert_fast_path_used(capfd, lambda: _sql_ids(table, "apple"))

        # Explicit rebuild of a CDC table also produces a CDC-visible split.
        table.build_text_index(rebuild=True)
        assert _ordered_ids(table, "apple") == [3]
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "banana"))
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


def test_cdc_daft_write_rebuilds_visible_text_index() -> None:
    """Daft writes on CDC tables also rebuild a CDC-visible text index."""
    daft = pytest.importorskip("daft")
    catalog = _catalog()
    name = "text_cdc_daft_visible"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    table = catalog.create_table(
        name,
        path=f"file://{table_path}",
        schema=_schema(),
        primary_keys=["id"],
        hash_bucket_num=1,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        table.write_daft(
            daft.from_arrow(
                _batch([(1, "apple pie", "insert"), (2, "banana bread", "insert")])
            )
        )
        assert _ordered_ids(table, "apple") == [1]
        table.write_daft(daft.from_arrow(_batch([(1, "cherry tart", "update")])))
        assert _ordered_ids(table, "apple") == []
        assert _ordered_ids(table, "cherry") == [1]
        assert _ordered_ids(table, "banana") == [2]
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)
