# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Ordered Python text scan matches DataFusion SQL semantics.

The low-level scan remains a per-bucket candidate interface unless
``text_search_order_by`` and ``text_search_limit`` are requested.  With those
options the scan applies the same global BM25 top-k as the SQL path:

* candidate budget per bucket = ``max(10 * limit, 100)``;
* scores are read internally for sorting;
* output is ordered by BM25 score (ties by primary key) and truncated to
  ``limit``;
* the internal score column is hidden unless ``text_search_scores=true``.

Requires a live PostgreSQL metadata store.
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
        ]
    )


def _rows_table(rows: list[tuple[int, str]]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.uint64()),
            "body": pa.array([row[1] for row in rows], type=pa.string()),
        },
        schema=_schema(),
    )


def _create_table(
    name: str, *, hash_bucket_num: int = 2, tokenizer: str = "default"
) -> tuple[object, str]:
    cat = _catalog()
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        cat.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    table = cat.create_table(
        name,
        path=f"file://{table_path}",
        schema=_schema(),
        primary_keys=["id"],
        hash_bucket_num=hash_bucket_num,
        text_index=[{"column": "body", "tokenizer": tokenizer}],
    )
    table.write_arrow(
        _rows_table(
            [
                (1, "apple apple apple pie"),
                (2, "apple pie"),
                (3, "apple tart"),
                (4, "banana bread"),
                (5, "apple banana"),
                # Equal text => equal BM25 score; both entries must use the
                # same primary-key tie-break.
                (6, "apple pie"),
                (7, "apple pie"),
            ]
        )
    )
    return table, table_path


def _ordered_scan(table: object, query: str, limit: int, *, scores: bool = False):
    options = {
        "text_search_query": query,
        "text_search_order_by": "true",
        "text_search_limit": str(limit),
    }
    if scores:
        options["text_search_scores"] = "true"
    cols = ("id", "__lakesoul_text_score") if scores else ("id",)
    return table.scan(columns=cols).options(reader_options=options)


def _sql_ids(table: object, query: str, limit: int) -> list[int]:
    literal = "'" + query.replace("'", "''") + "'"
    sql = (
        f'SELECT id FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    session = table.catalog.session()
    return [int(value) for value in session.sql(sql).column("id").to_pylist()]


def test_ordered_scan_matches_sql_and_hides_score() -> None:
    table, table_path = _create_table("text_scan_order_match")
    try:
        for limit in (1, 2, 3, 5):
            scanned = _ordered_scan(table, "apple", limit).to_arrow_table()
            ids = [int(value) for value in scanned.column("id").to_pylist()]
            assert ids == _sql_ids(table, "apple", limit)
            assert "__lakesoul_text_score" not in scanned.column_names
            assert len(ids) == min(limit, 6)

        with_score = _ordered_scan(table, "apple", 2, scores=True).to_arrow_table()
        assert "__lakesoul_text_score" in with_score.column_names
        assert with_score.column("id").to_pylist() == _sql_ids(table, "apple", 2)
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_batches_and_reader() -> None:
    table, table_path = _create_table("text_scan_order_batches", hash_bucket_num=1)
    try:
        batches = _ordered_scan(table, "apple", 3).to_batches()
        rows = pa.Table.from_batches(list(batches)).column("id").to_pylist()
        assert rows == _sql_ids(table, "apple", 3)

        reader = _ordered_scan(table, "apple", 3).to_reader()
        rows = reader.read_all().column("id").to_pylist()
        assert rows == _sql_ids(table, "apple", 3)
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_to_daft_matches_sql() -> None:
    table, table_path = _create_table("text_scan_order_daft", hash_bucket_num=1)
    try:
        result = _ordered_scan(table, "apple", 3).to_daft().collect().to_arrow()
        assert result.column("id").to_pylist() == _sql_ids(table, "apple", 3)
        assert "__lakesoul_text_score" not in result.column_names

        with_score = (
            _ordered_scan(table, "apple", 3, scores=True).to_daft().collect().to_arrow()
        )
        assert with_score.column("id").to_pylist() == _sql_ids(table, "apple", 3)
        assert "__lakesoul_text_score" in with_score.column_names
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_repeated_zero_result_scan_releases_multibucket_leases() -> None:
    table, table_path = _create_table(
        "text_scan_order_lease_release", hash_bucket_num=4
    )
    try:
        for _ in range(12):
            empty = _ordered_scan(table, "no_such_term_83d1", 5).to_arrow_table()
            assert empty.num_rows == 0
            matches = _ordered_scan(table, "apple", 3).to_arrow_table()
            assert matches.column("id").to_pylist() == _sql_ids(table, "apple", 3)
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_validates_limit() -> None:
    table, table_path = _create_table("text_scan_order_validation")
    try:
        scan = table.scan(columns=("id",)).options(
            reader_options={
                "text_search_query": "apple",
                "text_search_order_by": "true",
            }
        )
        with pytest.raises(ValueError, match="text_search_limit"):
            scan.to_arrow_table()

        scan = table.scan(columns=("id",)).options(
            reader_options={
                "text_search_query": "apple",
                "text_search_limit": "10",
            }
        )
        with pytest.raises(ValueError, match="text_search_order_by"):
            scan.to_arrow_table()

        scan = table.scan(columns=("id",)).options(
            reader_options={
                "text_search_query": "apple",
                "text_search_order_by": "true",
                "text_search_limit": "0",
            }
        )
        with pytest.raises(ValueError, match="text_search_limit"):
            scan.to_arrow_table()
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_natural_language_punctuation_stays_on_or_path() -> None:
    cat = _catalog()
    name = "text_scan_order_query_syntax"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        cat.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    table = cat.create_table(
        name,
        path=f"file://{table_path}",
        schema=_schema(),
        primary_keys=["id"],
        hash_bucket_num=1,
        text_index=[{"column": "body", "tokenizer": "default"}],
    )
    try:
        table.write_arrow(
            _rows_table(
                [
                    (1, "COVID-19 vaccine"),
                    (2, "covid 19 vaccine"),
                    (3, "banana"),
                    (4, "apple pie"),
                    (5, "banana pie"),
                ]
            )
        )
        # Hyphenated natural-language queries are tokenized as ordinary terms,
        # so "COVID-19" behaves like "COVID 19" rather than QueryParser syntax.
        assert _ordered_scan(table, "COVID-19", 10).to_arrow_table().column(
            "id"
        ).to_pylist() == [1, 2]
        assert _ordered_scan(table, "COVID 19", 10).to_arrow_table().column(
            "id"
        ).to_pylist() == [1, 2]
        # Explicit boolean syntax still uses the query parser.
        assert _ordered_scan(table, "apple AND pie", 10).to_arrow_table().column(
            "id"
        ).to_pylist() == [4]
        assert _ordered_scan(
            table, "(apple OR banana) AND pie", 10
        ).to_arrow_table().column("id").to_pylist() == [4, 5]
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_excludes_stale_rows_and_keeps_candidates_per_bucket() -> None:
    table, table_path = _create_table(
        "text_scan_order_upsert", hash_bucket_num=2, tokenizer="jieba"
    )
    try:
        # Update a previously matching row so the index contains a stale entry.
        table.write_arrow(
            _rows_table([(3, "banana bread")]),
        )
        scanned = _ordered_scan(table, "apple", 2).to_arrow_table()
        ids = [int(value) for value in scanned.column("id").to_pylist()]
        assert 3 not in ids
        assert ids == _sql_ids(table, "apple", 2)
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)
