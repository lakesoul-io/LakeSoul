# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Daft text search through the native Tantivy index.

Validates that a Daft query can use the text index for full-text filtering:

- ``scan.options(reader_options={...}).to_daft()`` runs the per-bucket
  Tantivy search inside the native reader with shared query-wide BM25
  statistics;
- ``lakesoul.daft.text_search`` returns exact matches (the native reader
  verifies candidates against the current rows, so stale index entries do
  not leak);
- Chinese segmentation via jieba, updates, and validation errors.

Requires a live PostgreSQL metadata store.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog
from lakesoul import index as _index

NAMESPACE = "default"

ROWS = [
    (1, "The quick brown fox jumps over the lazy dog"),
    (2, "A fast brown fox leaps over a sleepy dog"),
    (3, "Rust systems programming with DataFusion"),
    (4, "机器学习与倒排索引"),
    (5, "全文检索和布尔查询"),
]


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
    name: str,
    *,
    text_index: list[dict] | None = None,
    hash_bucket_num: int = 2,
):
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
        text_index=text_index if text_index is not None else [{"column": "body"}],
    )
    return table, table_path


def _text_index_files(table) -> list[str]:
    """Files under the table's ``_text_index`` directory."""
    root = Path(str(table.path).removeprefix("file://")) / "_text_index"
    if not root.exists():
        return []
    return sorted(
        str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()
    )


def _run_text_worker(table, result) -> None:
    """Simulate the deferred maintenance worker's catch-up for one commit."""
    _index.incremental_build_index("text", table=table, file_infos=list(result.files))


def _write(table, rows: list[tuple[int, str]]) -> None:
    """Commit data only, verify no text shard is published, then catch up."""
    before = _text_index_files(table)
    result = table.write_arrow(_rows_table(rows))
    assert _text_index_files(table) == before, (
        "write_arrow must commit data only; no text index shard may be published"
    )
    _run_text_worker(table, result)


def test_daft_text_search_candidates() -> None:
    """to_daft() + reader_options returns the bucket's matching rows."""
    table, table_path = _create_table("text_daft_candidates")
    try:
        _write(table, ROWS)
        result = (
            table.scan(columns=("id", "body"))
            .options(
                reader_options={
                    "text_search_query": "fox",
                    "text_search_top_k": "10",
                }
            )
            .to_daft()
            .collect()
            .to_arrow()
        )
        ids = set(result.column("id").to_pylist())
        assert ids == {1, 2}, f"unexpected hits: {ids}"
        assert "body" in result.column_names
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_text_search_api_matches_exactly() -> None:
    """text_search returns exactly the rows containing the query terms."""
    from lakesoul.daft import text_search

    table, table_path = _create_table("text_daft_api")
    try:
        _write(table, ROWS)
        result = text_search(table, "fox", top_k=10)
        collected = result.collect().to_arrow()
        assert collected.column_names == ["id", "body"], collected.column_names
        ids = set(collected.column("id").to_pylist())
        assert ids == {1, 2}, f"unexpected hits: {ids}"

        none = text_search(table, "elephant", top_k=10).collect().to_arrow()
        assert none.num_rows == 0

        chinese = text_search(table, "倒排索引", top_k=10).collect().to_arrow()
        assert chinese.column("id").to_pylist() == [4]
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_text_search_drops_stale_rows() -> None:
    """A row whose text was updated no longer matches its old terms."""
    from lakesoul.daft import text_search

    table, table_path = _create_table("text_daft_stale")
    try:
        _write(table, ROWS)
        # Upsert id=4 with unrelated text: the base split still holds the old
        # document, but the exact verification pass must drop it.
        _write(table, [(4, "全新的内容主题")])

        result = text_search(table, "倒排索引", top_k=10).collect().to_arrow()
        assert result.num_rows == 0, result.to_pylist()

        updated = text_search(table, "内容主题", top_k=10).collect().to_arrow()
        assert updated.column("id").to_pylist() == [4]
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def _sql_text_ids_scores(
    table, query: str, limit: int
) -> tuple[list[int], list[float]]:
    literal = "'" + query.replace("'", "''") + "'"
    sql = (
        f'SELECT id, text_score(body, {literal}) AS "__lakesoul_text_score" '
        f'FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT {limit}"
    )
    rows = table.catalog.session().sql(sql)
    return (
        [int(value) for value in rows.column("id").to_pylist()],
        [float(value) for value in rows.column("__lakesoul_text_score").to_pylist()],
    )


def test_text_search_returns_global_topk_in_order() -> None:
    """The result is the global top-k, best BM25 score first."""
    from lakesoul.daft import text_search

    for hash_bucket_num in (1, 2, 4):
        table, table_path = _create_table(
            f"text_daft_order_{hash_bucket_num}", hash_bucket_num=hash_bucket_num
        )
        try:
            _write(
                table,
                [
                    (1, "apple apple apple"),
                    (2, "apple apple banana"),
                    (3, "apple banana banana"),
                    (4, "banana banana banana"),
                ],
            )
            # All buckets must rank with the query-wide BM25 statistics;
            # per-bucket local statistics differ as soon as rows are split.
            for top_k in (2, 3, 10):
                expected, _ = _sql_text_ids_scores(table, "apple", top_k)
                got = (
                    text_search(table, "apple", top_k=top_k)
                    .collect()
                    .to_arrow()
                    .column("id")
                    .to_pylist()
                )
                assert got == expected, f"top_k={top_k}: {got} != {expected}"
        finally:
            table.drop()
            shutil.rmtree(table_path, ignore_errors=True)


def test_text_search_with_score_exposes_bm25() -> None:
    from lakesoul.daft import text_search

    for hash_bucket_num in (1, 2, 4):
        table, table_path = _create_table(
            f"text_daft_score_{hash_bucket_num}", hash_bucket_num=hash_bucket_num
        )
        try:
            _write(
                table,
                [
                    (1, "apple apple apple"),
                    (2, "apple apple banana"),
                    (3, "apple banana banana"),
                ],
            )
            scored = (
                text_search(table, "apple", top_k=3, with_score=True)
                .collect()
                .to_arrow()
            )
            assert scored.column_names == ["id", "body", "__lakesoul_text_score"]
            ids = scored.column("id").to_pylist()
            scores = scored.column("__lakesoul_text_score").to_pylist()
            expected_ids, expected_scores = _sql_text_ids_scores(table, "apple", 3)
            assert ids == expected_ids, ids
            assert scores == pytest.approx(expected_scores), scores

            # Scores are dropped unless explicitly requested.
            plain = text_search(table, "apple", top_k=3).collect().to_arrow()
            assert plain.column_names == ["id", "body"]
        finally:
            table.drop()
            shutil.rmtree(table_path, ignore_errors=True)


def test_text_search_validation() -> None:
    from lakesoul.daft import text_search

    cat = _catalog()
    name = "text_daft_validation"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        cat.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("body", pa.string(), False),
            pa.field("title", pa.string(), False),
        ]
    )
    table = cat.create_table(
        name,
        path=f"file://{table_path}",
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        text_index=[{"column": "body"}, {"column": "title"}],
    )
    try:
        with pytest.raises(ValueError, match="multiple text columns"):
            text_search(table, "fox")
        with pytest.raises(ValueError, match="not declared"):
            text_search(table, "fox", column="missing")
        with pytest.raises(ValueError, match="query must not be empty"):
            text_search(table, "  ")
        with pytest.raises(TypeError, match="query must be a string"):
            text_search(table, 42)  # type: ignore[arg-type]
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_daft_write_is_deferred_and_explicit_maintenance_catches_up() -> None:
    """write_daft commits data only; explicit distributed maintenance catches up."""
    import daft

    from lakesoul.daft import text_search
    from lakesoul.daft.index_build import build_index_daft

    table, table_path = _create_table("text_daft_write")
    try:
        before = _text_index_files(table)
        result = table.write_daft(daft.from_arrow(_rows_table(ROWS)))
        assert _text_index_files(table) == before, (
            "write_daft must commit data only; no text index shard may be published"
        )

        # Explicit distributed maintenance over the committed files (what the
        # deferred worker or an operator runs) makes the index searchable.
        build_index_daft(table, result)
        assert _text_index_files(table) != before

        ids = set(
            text_search(table, "fox", top_k=10)
            .collect()
            .to_arrow()
            .column("id")
            .to_pylist()
        )
        assert ids == {1, 2}, f"unexpected hits: {ids}"
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_text_search_rejects_uncovered_pending_files() -> None:
    """Python/Daft scans fail instead of returning a partial pending-tail view."""
    from lakesoul.daft import text_search

    table, table_path = _create_table("text_daft_pending_tail")
    try:
        _write(table, ROWS)
        # Commit data only: active files now include a file that no text shard
        # covers.  The SQL executor would scan that tail exactly; the native
        # reader has no hybrid path, so it must fail rather than hide rows.
        table.write_arrow(_rows_table([(6, "A new quick fox appears")]))
        with pytest.raises(Exception, match="maintenance|pending-tail|does not cover"):
            text_search(table, "fox", top_k=10).collect()
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_sparse_write_into_bucket_without_text_shard() -> None:
    """A sparse write can reach a bucket that has no text shard.

    The initial write publishes a shard for its hash bucket.  The later sparse
    batch omits the text column and spreads across both buckets, so the other
    bucket has no shard at all.  Both the Arrow ordered scan and the Daft text
    API must skip that bucket instead of failing shard resolution.
    """
    from lakesoul.daft import text_search

    cat = _catalog()
    name = "text_sparse_bucket_without_shard"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        cat.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("body", pa.string()),
        ]
    )
    table = cat.create_table(
        name,
        path=f"file://{table_path}",
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=2,
        text_index=[{"column": "body"}],
    )
    try:
        table.write_arrow(
            pa.table(
                {
                    "id": pa.array([1], type=pa.uint64()),
                    "body": pa.array(["apple pie"]),
                }
            )
        )
        table.build_text_index()
        # No "body" column: the sparse batch lands in both hash buckets, but
        # only the first bucket can have a text shard.
        table.write_arrow(
            pa.table({"id": pa.array(range(2, 1001), type=pa.uint64())})
        )
        scanned = (
            table.scan(columns=("id",))
            .options(
                reader_options={
                    "text_search_query": "apple",
                    "text_search_order_by": "true",
                    "text_search_limit": "10",
                }
            )
            .to_arrow_table()
        )
        assert scanned.column("id").to_pylist() == [1]
        matches = text_search(table, "apple").collect().to_arrow()
        assert matches.column("id").to_pylist() == [1]
        assert matches.column("body").to_pylist() == ["apple pie"]
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_build_text_index_explicit() -> None:
    """The catalog build API publishes the index for an already committed write."""
    from lakesoul.daft import text_search

    table, table_path = _create_table("text_build_explicit")
    try:
        before = _text_index_files(table)
        table.write_arrow(_rows_table(ROWS))
        assert _text_index_files(table) == before, (
            "write_arrow must commit data only; no text index shard may be published"
        )

        result = table.build_text_index(rebuild=True)
        assert result["status"] == "ok", result
        assert result["text_column"] == "body"
        assert _text_index_files(table) != before
        ids = set(
            text_search(table, "fox", top_k=10)
            .collect()
            .to_arrow()
            .column("id")
            .to_pylist()
        )
        assert ids == {1, 2}, f"unexpected hits: {ids}"
    finally:
        table.drop()
        shutil.rmtree(table_path, ignore_errors=True)


def test_text_index_config_is_validated_before_metadata() -> None:
    """create_table rejects unusable text indexes before creating metadata."""
    cat = _catalog()
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("vec", pa.list_(pa.float32(), 4), False),
        ]
    )
    with pytest.raises(ValueError, match="not found in table schema"):
        cat.create_table(
            "text_invalid_column",
            path="file:///tmp/lakesoul_test/text_invalid_column",
            schema=schema,
            primary_keys=["id"],
            text_index=[{"column": "body"}],
        )
    with pytest.raises(ValueError, match="must be Utf8"):
        cat.create_table(
            "text_invalid_type",
            path="file:///tmp/lakesoul_test/text_invalid_type",
            schema=schema,
            primary_keys=["id"],
            text_index=[{"column": "vec"}],
        )
    with pytest.raises(ValueError, match="unsupported tokenizer"):
        cat.create_table(
            "text_invalid_tokenizer",
            path="file:///tmp/lakesoul_test/text_invalid_tokenizer",
            schema=_schema(),
            primary_keys=["id"],
            text_index=[{"column": "body", "tokenizer": "nope"}],
        )
