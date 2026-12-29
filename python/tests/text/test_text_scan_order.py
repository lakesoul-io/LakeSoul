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

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog
from lakesoul import index as _index
from lakesoul.metadata.const import DaoType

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


def _text_index_files(table: object) -> list[str]:
    """Files under the table's ``_text_index`` directory."""
    root = Path(str(table.path).removeprefix("file://")) / "_text_index"
    if not root.exists():
        return []
    return sorted(
        str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()
    )


def _write_and_maintain(table: object, rows: list[tuple[int, str]]) -> None:
    """Commit data only, verify no text shard is published, then catch up."""
    before = _text_index_files(table)
    result = table.write_arrow(_rows_table(rows))
    assert _text_index_files(table) == before, (
        "write_arrow must commit data only; no text index shard may be published"
    )
    _index.incremental_build_index("text", table=table, file_infos=list(result.files))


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
    _write_and_maintain(
        table,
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
        ],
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


def _sql_column(table: object, query: str, limit: int, column: str) -> list[object]:
    literal = "'" + query.replace("'", "''") + "'"
    sql = (
        f'SELECT {column} FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    session = table.catalog.session()
    return session.sql(sql).column(column).to_pylist()


def _sql_ids(table: object, query: str, limit: int) -> list[int]:
    return [int(value) for value in _sql_column(table, query, limit, "id")]


def _sql_scores(table: object, query: str, limit: int) -> list[float]:
    literal = "'" + query.replace("'", "''") + "'"
    sql = (
        f'SELECT text_score(body, {literal}) AS "__lakesoul_text_score" '
        f'FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    session = table.catalog.session()
    return [
        float(value)
        for value in session.sql(sql).column("__lakesoul_text_score").to_pylist()
    ]


def _ordered_options(query: str, limit: int) -> dict[str, str]:
    return {
        "text_search_query": query,
        "text_search_order_by": "true",
        "text_search_limit": str(limit),
    }


def _text_lease_ids(marker: str) -> set[str]:
    """Read-only probe of text index_lease rows for a table marker."""
    psql = shutil.which("psql")
    assert psql, "psql is required to observe text index lease release"
    configured = os.environ.get(
        "LAKESOUL_PG_URL",
        "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
    ).removeprefix("jdbc:")
    parsed = urlparse(configured)
    assert parsed.scheme in {"postgres", "postgresql"}
    env = os.environ.copy()
    env["PGPASSWORD"] = os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test")
    env["PGOPTIONS"] = "-c default_transaction_read_only=on -c statement_timeout=5000"
    literal = "'" + marker.replace("'", "''") + "'"
    sql = (
        "SELECT l.lease_id FROM index_lease l "
        "JOIN index_shard s ON s.shard_id = l.shard_id "
        f"WHERE s.kind = 'text' AND s.index_prefix LIKE {literal}"
    )
    result = subprocess.run(
        [
            psql,
            "-X",
            "--no-psqlrc",
            "-tA",
            "--set=ON_ERROR_STOP=1",
            "--host",
            parsed.hostname or "localhost",
            "--port",
            str(parsed.port or 5432),
            "--username",
            os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test"),
            "--dbname",
            parsed.path.lstrip("/"),
            "--command",
            sql,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    assert result.returncode == 0, (
        "read-only index_lease observation failed: " + result.stderr
    )
    return {line.strip() for line in result.stdout.splitlines() if line.strip()}


def _assert_text_leases_released(marker: str, baseline: set[str]) -> None:
    deadline = time.monotonic() + 5.0
    while True:
        current = _text_lease_ids(marker) - baseline
        if not current:
            return
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"text index leases were not released: {sorted(current)}"
            )
        time.sleep(0.05)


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
        # Cross-bucket scores must use the same global BM25 statistics as SQL.
        assert with_score.column("__lakesoul_text_score").to_pylist() == pytest.approx(
            _sql_scores(table, "apple", 2)
        )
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


@pytest.mark.parametrize("hash_bucket_num", [1, 2])
def test_ordered_scan_to_daft_matches_sql(hash_bucket_num: int) -> None:
    table, table_path = _create_table(
        f"text_scan_order_daft_{hash_bucket_num}", hash_bucket_num=hash_bucket_num
    )
    try:
        result = _ordered_scan(table, "apple", 3).to_daft().collect().to_arrow()
        assert result.column("id").to_pylist() == _sql_ids(table, "apple", 3)
        assert "__lakesoul_text_score" not in result.column_names

        with_score = (
            _ordered_scan(table, "apple", 3, scores=True).to_daft().collect().to_arrow()
        )
        assert with_score.column("id").to_pylist() == _sql_ids(table, "apple", 3)
        assert "__lakesoul_text_score" in with_score.column_names
        # Daft shares the native reader; multi-bucket scores must match SQL's
        # global BM25 statistics rather than per-bucket local statistics.
        assert with_score.column("__lakesoul_text_score").to_pylist() == pytest.approx(
            _sql_scores(table, "apple", 3)
        )
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_repeated_zero_result_scan_releases_multibucket_leases() -> None:
    table, table_path = _create_table(
        "text_scan_order_lease_release", hash_bucket_num=4
    )
    marker = f"%{table.name}%"
    baseline_leases = _text_lease_ids(marker)
    try:
        for _ in range(12):
            empty = _ordered_scan(table, "no_such_term_83d1", 5).to_arrow_table()
            assert empty.num_rows == 0
            matches = _ordered_scan(table, "apple", 3).to_arrow_table()
            assert matches.column("id").to_pylist() == _sql_ids(table, "apple", 3)
        _assert_text_leases_released(marker, baseline_leases)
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

        scan = table.scan(columns=("id",)).options(
            reader_options={
                "text_search_query": "apple",
                "text_search_order_by": "false",
                "text_search_limit": "10",
            }
        )
        with pytest.raises(ValueError, match="text_search_order_by"):
            scan.to_arrow_table()
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_projection_without_primary_key_keeps_tie_break() -> None:
    table, table_path = _create_table("text_scan_order_projection", hash_bucket_num=1)
    options = _ordered_options("apple", 3)
    try:
        # With one bucket, rows 2/3/5/6/7 have equal BM25 scores; the tie-break
        # is primary key ascending, so the top three are 1 (higher tf), 2, 3.
        # Sorting by PK requires reading it even when only body was projected.
        assert _sql_ids(table, "apple", 3) == [1, 2, 3]
        expected_bodies = _sql_column(table, "apple", 3, "body")

        scanned = (
            table.scan(columns=("body",)).options(reader_options=options)
        ).to_arrow_table()
        assert scanned.column_names == ["body"]
        assert scanned.column("body").to_pylist() == expected_bodies

        chained = (
            table.scan().select("body").options(reader_options=options).to_arrow_table()
        )
        assert chained.column_names == ["body"]
        assert chained.column("body").to_pylist() == expected_bodies

        daft = (
            table.scan(columns=("body",))
            .options(reader_options=options)
            .to_daft()
            .collect()
            .to_arrow()
        )
        assert daft.column_names == ["body"]
        assert daft.column("body").to_pylist() == expected_bodies
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_keeps_explicitly_projected_score() -> None:
    table, table_path = _create_table(
        "text_scan_order_explicit_score", hash_bucket_num=1
    )
    options = _ordered_options("apple", 3)
    try:
        expected_ids = _sql_ids(table, "apple", 3)
        expected_scores = _sql_scores(table, "apple", 3)

        both = (
            table.scan(columns=("id", "__lakesoul_text_score"))
            .options(reader_options=options)
            .to_arrow_table()
        )
        assert both.column_names == ["id", "__lakesoul_text_score"]
        assert both.column("id").to_pylist() == expected_ids
        assert both.column("__lakesoul_text_score").to_pylist() == pytest.approx(
            expected_scores
        )

        score_only = (
            table.scan(columns=("__lakesoul_text_score",))
            .options(reader_options=options)
            .to_arrow_table()
        )
        assert score_only.column_names == ["__lakesoul_text_score"]
        assert score_only.column("__lakesoul_text_score").to_pylist() == pytest.approx(
            expected_scores
        )

        # Payload + explicit score falls back to verified row reads; the
        # internal PK used for verification/sorting must not be returned.
        body_and_score = (
            table.scan(columns=("body", "__lakesoul_text_score"))
            .options(reader_options=options)
            .to_arrow_table()
        )
        assert body_and_score.column_names == ["body", "__lakesoul_text_score"]
        assert body_and_score.column("body").to_pylist() == _sql_column(
            table, "apple", 3, "body"
        )
        assert body_and_score.column(
            "__lakesoul_text_score"
        ).to_pylist() == pytest.approx(expected_scores)

        daft = (
            table.scan(columns=("id", "__lakesoul_text_score"))
            .options(reader_options=options)
            .to_daft()
            .collect()
            .to_arrow()
        )
        assert daft.column_names == ["id", "__lakesoul_text_score"]
        assert daft.column("id").to_pylist() == expected_ids
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_accepts_false_and_rejects_config_apis() -> None:
    table, table_path = _create_table("text_scan_order_false_option")
    try:
        disabled = (
            table.scan(columns=("id",))
            .options(
                reader_options={
                    "text_search_query": "apple",
                    "text_search_order_by": "false",
                }
            )
            .to_arrow_table()
        )
        assert disabled.column_names == ["id"]
        assert disabled.num_rows > 0

        ordered = _ordered_scan(table, "apple", 3)
        with pytest.raises(ValueError, match="not supported for to_arrow_dataset"):
            ordered.to_arrow_dataset()
        with pytest.raises(ValueError, match="not supported for to_scan_config"):
            ordered.to_scan_config()
        # The schema property still resolves the underlying scan schema.
        assert "__lakesoul_text_score" in ordered.schema.names
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_rejects_uncovered_pending_files() -> None:
    """A deferred write must fail, not return a partial index-only result."""
    table, table_path = _create_table("text_scan_order_pending_tail")
    try:
        table.write_arrow(_rows_table([(8, "apple pending")]))
        with pytest.raises(
            RuntimeError, match="does not cover|maintenance|pending-tail"
        ):
            _ordered_scan(table, "apple", 3).to_arrow_table()
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_ordered_scan_rejects_analyzer_mismatch() -> None:
    """An index built with another analyzer must not be silently searched."""
    table, table_path = _create_table(
        "text_scan_order_analyzer_mismatch", tokenizer="default"
    )
    try:
        properties = dict(table.properties)
        properties["text_index_columns"] = json.dumps(
            [{"column": "body", "tokenizer": "jieba"}]
        )
        changed = table.catalog._client.exec_update(
            DaoType.UpdateTableInfoPropertiesById,
            [table.id, json.dumps(properties)],
        )
        assert changed == 1
        reloaded = table.catalog.table(table.name)
        with pytest.raises(RuntimeError, match="different analyzer"):
            _ordered_scan(reloaded, "apple", 3).to_arrow_table()
        # The analyzer guard applies to ordinary candidate scans too; they
        # cannot repair an index built with another tokenizer by verification.
        with pytest.raises(RuntimeError, match="different analyzer"):
            reloaded.scan(columns=("id",)).options(
                reader_options={"text_search_query": "apple"}
            ).to_arrow_table()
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
        _write_and_maintain(
            table,
            [
                (1, "COVID-19 vaccine"),
                (2, "covid 19 vaccine"),
                (3, "banana"),
                (4, "apple pie"),
                (5, "banana pie"),
            ],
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
        _write_and_maintain(table, [(3, "banana bread")])
        scanned = _ordered_scan(table, "apple", 2).to_arrow_table()
        ids = [int(value) for value in scanned.column("id").to_pylist()]
        assert 3 not in ids
        assert ids == _sql_ids(table, "apple", 2)
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)
