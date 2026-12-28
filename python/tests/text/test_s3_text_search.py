# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""S3 end-to-end text search (opt-in integration test).

Writes a text-indexed table to an S3-compatible store through the
catalog-level IO configuration, builds the deferred text index with the
explicit ``build_text_index()`` entry point, and checks that the Python native
ordered scan and DataFusion SQL (``text_match``/``text_score``) agree on exact
results and global BM25 scores.  Updates and deletes then follow the same
path and must stay exact.

The test is skipped unless a test endpoint and bucket are configured, so
ordinary CI runs stay local::

    LAKESOUL_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \\
    LAKESOUL_TEST_S3_BUCKET=lakesoul-text-bm25-bench \\
    LAKESOUL_TEST_S3_ACCESS_KEY=minioadmin \\
    LAKESOUL_TEST_S3_SECRET_KEY=minioadmin \\
    pytest python/tests/text/test_s3_text_search.py

``LAKESOUL_TEST_S3_PREFIX`` (default ``pytest-text-s3``) scopes the objects
written by a run; each test still uses a unique path below it.
"""

from __future__ import annotations

import os
import re
from uuid import uuid4

import pyarrow as pa
import pyarrow.fs as pafs
import pytest

from lakesoul import LakeSoulCatalog

NAMESPACE = "default"
ENDPOINT = os.environ.get("LAKESOUL_TEST_S3_ENDPOINT")
BUCKET = os.environ.get("LAKESOUL_TEST_S3_BUCKET")
# Fallback defaults match the local MinIO used by the other S3 tests; CI
# exports RustFS credentials (the env values always win over these defaults).
ACCESS = os.environ.get("LAKESOUL_TEST_S3_ACCESS_KEY", "minioadmin")
SECRET = os.environ.get("LAKESOUL_TEST_S3_SECRET_KEY", "minioadmin")
REGION = os.environ.get("LAKESOUL_TEST_S3_REGION", "us-east-1")
PREFIX_ROOT = os.environ.get("LAKESOUL_TEST_S3_PREFIX", "pytest-text-s3").strip("/")

pytestmark = pytest.mark.skipif(
    not (ENDPOINT and BUCKET),
    reason=(
        "set LAKESOUL_TEST_S3_ENDPOINT/LAKESOUL_TEST_S3_BUCKET to run the "
        "S3 text search test"
    ),
)


def _s3_options() -> dict[str, str]:
    return {
        "fs.s3a.endpoint": ENDPOINT,
        "fs.s3a.bucket": BUCKET,
        "fs.s3a.access.key": ACCESS,
        "fs.s3a.secret.key": SECRET,
        "fs.s3a.path.style.access": "true",
        "fs.s3a.region": REGION,
    }


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog.from_env(
        namespace=NAMESPACE,
        object_store_options=_s3_options(),
        warehouse_prefix=f"s3://{BUCKET}",
    )


def _s3():
    scheme = "http" if ENDPOINT.startswith("http://") else "https"
    return pafs.S3FileSystem(
        access_key=ACCESS,
        secret_key=SECRET,
        endpoint_override=ENDPOINT,
        scheme=scheme,
    )


def _index_files(table_path: str) -> list[str]:
    """Files under the table's ``_text_index`` prefix in object storage."""
    root = table_path.removeprefix("s3://").rstrip("/")
    filesystem = _s3()
    try:
        infos = filesystem.get_file_info(pafs.FileSelector(root, recursive=True))
    except FileNotFoundError:
        return []
    return sorted(
        info.path
        for info in infos
        if info.type == pafs.FileType.File and "/_text_index/" in info.path
    )


def _cleanup(catalog: LakeSoulCatalog, name: str, table_path: str) -> None:
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:  # noqa: BLE001 - best-effort test cleanup
        pass
    try:
        _s3().delete_dir(table_path.removeprefix("s3://").rstrip("/"))
    except Exception:  # noqa: BLE001 - best-effort test cleanup
        pass


def _tokens(text: str | None) -> set[str]:
    return {
        token for token in re.split(r"[^0-9A-Za-z]+", (text or "").lower()) if token
    }


def _expected_ids(live: dict[int, str], term: str) -> list[int]:
    return sorted(
        identifier for identifier, body in live.items() if term in _tokens(body)
    )


def _sql_ids(
    table: object, term: str, *, limit: int = 1000, by_score: bool = False
) -> list[int]:
    literal = "'" + term.replace("'", "''") + "'"
    order = f"ORDER BY text_score(body, {literal}) DESC" if by_score else "ORDER BY id"
    sql = (
        f'SELECT id FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) {order} LIMIT {limit}"
    )
    result = table.catalog.session(reuse=False).sql(sql)
    return [int(value) for value in result.column("id").to_pylist()]


def _sql_scored_rows(
    table: object, term: str, *, limit: int = 1000
) -> tuple[list[int], list[float]]:
    """SQL's scored top-k form: text_score is only valid in ORDER BY + LIMIT."""
    literal = "'" + term.replace("'", "''") + "'"
    sql = (
        f'SELECT id, text_score(body, {literal}) AS "score" '
        f'FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    result = table.catalog.session(reuse=False).sql(sql)
    return (
        [int(value) for value in result.column("id").to_pylist()],
        [float(value) for value in result.column("score").to_pylist()],
    )


def _ordered_scan_rows(
    table: object, term: str, *, limit: int = 1000
) -> tuple[list[int], list[float]]:
    scanned = (
        table.scan(columns=("id", "__lakesoul_text_score"))
        .options(
            reader_options={
                "text_search_query": term,
                "text_search_order_by": "true",
                "text_search_limit": str(limit),
                "text_search_scores": "true",
            }
        )
        .to_arrow_table()
    )
    return (
        [int(value) for value in scanned.column("id").to_pylist()],
        [float(value) for value in scanned.column("__lakesoul_text_score").to_pylist()],
    )


def _assert_exact(
    table: object, live: dict[int, str], terms: list[str], label: str
) -> None:
    for term in terms:
        expected = _expected_ids(live, term)
        got = _sql_ids(table, term)
        assert got == expected, f"{label}: SQL term {term!r} ids {got} != {expected}"

        sql_ids, sql_scores = _sql_scored_rows(table, term)
        scan_ids, scan_scores = _ordered_scan_rows(table, term)
        assert set(sql_ids) == set(expected), (
            f"{label}: SQL ordered term {term!r} ids {sql_ids} != {expected}"
        )
        assert scan_ids == sql_ids, (
            f"{label}: native ordered scan ids {scan_ids} != SQL ids {sql_ids} "
            f"for {term!r}"
        )
        assert scan_scores == pytest.approx(sql_scores), (
            f"{label}: native ordered scan scores {scan_scores} != SQL scores "
            f"{sql_scores} for {term!r}"
        )


def _assert_index_only(capfd: pytest.CaptureFixture[str], query_call) -> None:
    capfd.readouterr()
    query_call()
    captured = capfd.readouterr()
    assert "text_index_only" in captured.err, (
        "expected the exact-cover index-only fast path; stderr was:\n" + captured.err
    )


def test_s3_text_deferred_build_upsert_and_queries(capfd, monkeypatch) -> None:
    """Non-CDC S3 table: deferred write, explicit build, upsert catch-up."""
    cat = _catalog()
    name = f"pytest_s3_text_{uuid4().hex[:8]}"
    table_path = f"s3://{BUCKET}/{PREFIX_ROOT}/{name}"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("body", pa.string()),
        ]
    )
    live: dict[int, str] = {
        1: "apple apple apple pie",
        2: "apple pie",
        3: "apple tart",
        4: "banana bread",
        5: "apple banana",
        6: "cherry cake",
        7: "date tart",
        8: "elderberry jam",
        9: "fig bread",
        10: "grape pie",
    }

    def write(rows: list[tuple[int, str]]):
        data = pa.table(
            {
                "id": pa.array([row[0] for row in rows], type=pa.int64()),
                "body": pa.array([row[1] for row in rows], type=pa.string()),
            },
            schema=schema,
        )
        for identifier, body in rows:
            live[identifier] = body
        return table.write_arrow(data, format="parquet")

    try:
        table = cat.create_table(
            name,
            path=table_path,
            schema=schema,
            namespace=NAMESPACE,
            primary_keys=["id"],
            hash_bucket_num=2,
            properties={"file_format": "parquet"},
            text_index=[{"column": "body", "tokenizer": "default"}],
        )
        write(list(live.items()))
        # Data writes commit data only: the text index is deferred.
        assert _index_files(table_path) == [], (
            "write_arrow must not publish a text index shard"
        )

        table.build_text_index()
        assert _index_files(table_path), "build_text_index produced no index objects"

        terms = ["apple", "banana", "cherry", "date", "pie", "tart"]
        _assert_exact(table, live, terms, "initial")

        # The exact-cover S3 proof must drive the native index-only fast path
        # for both the Python ordered scan and DataFusion SQL.
        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")
        _assert_index_only(
            capfd,
            lambda: _ordered_scan_rows(table, "apple"),
        )
        _assert_index_only(
            capfd,
            lambda: _sql_scored_rows(table, "apple"),
        )

        # Upsert: row 1 loses "apple" and gains "kiwi"; row 6 gains "apple";
        # row 11 is new.  The write is deferred and the stale proof must not
        # hide or resurrect rows while the exact fallback runs.
        indexed_before = _index_files(table_path)
        write(
            [
                (1, "kiwi tart"),
                (6, "apple cherry cake"),
                (11, "apple elderberry jam"),
            ]
        )
        assert _index_files(table_path) == indexed_before, (
            "upsert must not publish text index objects"
        )
        expected_apple = _expected_ids(live, "apple")
        assert expected_apple == [2, 3, 5, 6, 11]
        got_apple = _sql_ids(table, "apple")
        assert got_apple == expected_apple, (
            f"stale text proof returned {got_apple} instead of {expected_apple}"
        )
        assert _sql_ids(table, "kiwi") == [1]

        # Explicit catch-up (incremental build) makes the new state searchable
        # through the index while keeping both query paths identical.
        table.build_text_index()
        assert _index_files(table_path), "incremental build produced no index objects"
        _assert_exact(
            table,
            live,
            ["apple", "kiwi", "banana", "cherry", "pie", "tart"],
            "after-upsert",
        )
    finally:
        _cleanup(cat, name, table_path)


def test_s3_cdc_text_update_delete_and_queries(capfd, monkeypatch) -> None:
    """CDC S3 table: explicit rebuild after update/delete stays exact."""
    cat = _catalog()
    name = f"pytest_s3_text_cdc_{uuid4().hex[:8]}"
    table_path = f"s3://{BUCKET}/{PREFIX_ROOT}/{name}"
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("body", pa.string()),
            pa.field("op", pa.string(), nullable=False),
        ]
    )
    live: dict[int, str] = {
        1: "apple pie",
        2: "banana bread",
        3: "cherry tart",
        4: "date cake",
        5: "elderberry jam",
    }

    def write(rows: list[tuple[int, str, str]]):
        data = pa.table(
            {
                "id": pa.array([row[0] for row in rows], type=pa.uint64()),
                "body": pa.array([row[1] for row in rows], type=pa.string()),
                "op": pa.array([row[2] for row in rows], type=pa.string()),
            },
            schema=schema,
        )
        for identifier, body, op in rows:
            if op == "delete":
                live.pop(identifier, None)
            else:
                live[identifier] = body
        return table.write_arrow(data, format="parquet")

    try:
        table = cat.create_table(
            name,
            path=table_path,
            schema=schema,
            namespace=NAMESPACE,
            primary_keys=["id"],
            hash_bucket_num=2,
            properties={
                "file_format": "parquet",
                "use_cdc": "true",
                "lakesoul_cdc_change_column": "op",
            },
            text_index=[{"column": "body", "tokenizer": "default"}],
        )
        write(
            [
                (1, "apple pie", "insert"),
                (2, "banana bread", "insert"),
                (3, "cherry tart", "insert"),
                (4, "date cake", "insert"),
                (5, "elderberry jam", "insert"),
            ]
        )
        assert _index_files(table_path) == [], (
            "write_arrow must not publish a text index shard"
        )
        table.build_text_index()
        assert _index_files(table_path), "build_text_index produced no index objects"
        _assert_exact(
            table,
            live,
            ["apple", "banana", "cherry", "date", "elderberry"],
            "cdc-initial",
        )

        # Update row 1 and 3, delete row 2, insert row 6 in one CDC write.
        indexed_before = _index_files(table_path)
        write(
            [
                (1, "apple apple strudel", "update"),
                (2, "banana bread", "delete"),
                (3, "cherry cherry tart", "update"),
                (6, "banana apple bread", "insert"),
            ]
        )
        assert _index_files(table_path) == indexed_before, (
            "CDC write must not publish text index objects"
        )
        # Before the deferred rebuild the stale proof must not return deleted
        # rows or hide updated/inserted ones: SQL falls back to the exact
        # CDC-visible scan.
        assert _expected_ids(live, "banana") == [6]
        assert _expected_ids(live, "apple") == [1, 6]
        for term in ("apple", "banana", "cherry", "date", "elderberry", "pie"):
            got = _sql_ids(table, term)
            assert got == _expected_ids(live, term), (
                f"CDC stale index returned {got} for {term!r} before catch-up"
            )

        table.build_text_index()
        assert _index_files(table_path), "CDC rebuild produced no index objects"
        terms = ["apple", "banana", "cherry", "date", "elderberry", "pie"]
        _assert_exact(table, live, terms, "cdc-after-update-delete")

        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")
        _assert_index_only(
            capfd,
            lambda: _ordered_scan_rows(table, "apple"),
        )
        _assert_index_only(
            capfd,
            lambda: _sql_scored_rows(table, "apple"),
        )
    finally:
        _cleanup(cat, name, table_path)


def test_s3_ordered_scan_infers_bucket_without_explicit_option() -> None:
    """Bucket is part of the file URI, not a required reader option."""
    cat = _catalog()
    name = f"pytest_s3_text_no_bucket_{uuid4().hex[:8]}"
    table_path = f"s3://{BUCKET}/{PREFIX_ROOT}/{name}"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("body", pa.string()),
        ]
    )
    try:
        table = cat.create_table(
            name,
            path=table_path,
            schema=schema,
            namespace=NAMESPACE,
            primary_keys=["id"],
            hash_bucket_num=2,
            properties={"file_format": "parquet"},
            text_index=[{"column": "body", "tokenizer": "default"}],
        )
        table.write_arrow(
            pa.table(
                {
                    "id": pa.array([1, 2, 3], type=pa.int64()),
                    "body": pa.array(
                        ["apple pie", "apple tart", "banana bread"],
                        type=pa.string(),
                    ),
                },
                schema=schema,
            ),
            format="parquet",
        )
        table.build_text_index()
        expected = _sql_ids(table, "apple")

        options = {
            key: value
            for key, value in _s3_options().items()
            if key != "fs.s3a.bucket"
        }
        without_bucket = LakeSoulCatalog.from_env(
            namespace=NAMESPACE,
            object_store_options=options,
            warehouse_prefix=f"s3://{BUCKET}",
        )
        scanned = without_bucket.table(name)
        ids, _ = _ordered_scan_rows(scanned, "apple")
        assert ids == expected
    finally:
        _cleanup(cat, name, table_path)
