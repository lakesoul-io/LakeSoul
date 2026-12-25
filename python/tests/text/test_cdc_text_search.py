# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
# SPDX-License-Identifier: Apache-2.0

"""CDC tables: BM25 search over the visible snapshot and index-only fast path.

CDC writes can update or delete rows across several data files. Data writes
commit data only; the deferred text maintenance rebuilds the touched shards
from the merge-on-read CDC-visible rows (delete tombstones filtered) as a
single split covering every active file; that split is the exact-cover proof
used by the index-only fast path.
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
            pa.field("body", pa.string(), True),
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


def _partitioned_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("body", pa.string(), True),
            pa.field("op", pa.string(), False),
            pa.field("dt", pa.string(), False),
        ]
    )


def _partitioned_batch(rows: list[tuple[int, str, str, str]]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.uint64()),
            "body": pa.array([row[1] for row in rows], type=pa.string()),
            "op": pa.array([row[2] for row in rows], type=pa.string()),
            "dt": pa.array([row[3] for row in rows], type=pa.string()),
        },
        schema=_partitioned_schema(),
    )


def _sparse_batch(rows: list[tuple[int, str]]) -> pa.Table:
    """CDC batch without the text column (only id + change op)."""
    sparse_schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("op", pa.string(), False),
        ]
    )
    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.uint64()),
            "op": pa.array([row[1] for row in rows], type=pa.string()),
        },
        schema=sparse_schema,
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


def _sql_id_partition_rows(
    table: object, query: str, partition: str | None = None
) -> list[tuple[int, str]]:
    literal = "'" + query.replace("'", "''") + "'"
    where = f"dt = '{partition}' AND " if partition is not None else ""
    sql = (
        f'SELECT id, dt FROM "lakesoul"."{NAMESPACE}"."{table.name}" '
        f"WHERE {where}text_match(body, {literal}) "
        f"ORDER BY text_score(body, {literal}) DESC LIMIT 10"
    )
    session = table.catalog.session(reuse=False)
    result = session.sql(sql)
    return [
        (int(identifier), str(partition_value))
        for identifier, partition_value in zip(
            result.column("id").to_pylist(),
            result.column("dt").to_pylist(),
        )
    ]


def _text_index_files(table: object) -> list[str]:
    """Files under the table's ``_text_index`` directory."""
    root = Path(str(table.path).removeprefix("file://")) / "_text_index"
    if not root.exists():
        return []
    return sorted(
        str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()
    )


def _run_text_worker(table: object, result: object) -> None:
    """Simulate the deferred maintenance worker's CDC catch-up for one commit."""
    _index.incremental_build_index("text", table=table, file_infos=list(result.files))


def _write(table: object, data: pa.Table, *, format: str = "parquet"):
    """Commit data only, verify no text shard is published, then catch up."""
    before = _text_index_files(table)
    result = table.write_arrow(data, format=format)
    assert _text_index_files(table) == before, (
        "write_arrow must commit data only; no text index shard may be published"
    )
    _run_text_worker(table, result)
    return result


def _write_daft(table: object, dataframe: object):
    """Commit Daft data only, verify no text shard, then catch up."""
    before = _text_index_files(table)
    result = table.write_daft(dataframe)
    assert _text_index_files(table) == before, (
        "write_daft must commit data only; no text index shard may be published"
    )
    _run_text_worker(table, result)
    return result


def _assert_fast_path_used(capfd: pytest.CaptureFixture[str], query_call) -> None:
    capfd.readouterr()
    query_call()
    captured = capfd.readouterr()
    assert "text_index_only" in captured.err, (
        "expected the exact-cover index-only fast path; stderr was:\n" + captured.err
    )


@pytest.mark.parametrize("hash_bucket_num", [1, 2])
def test_cdc_text_search_uses_visible_rows_and_fast_path(
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    hash_bucket_num: int,
) -> None:
    catalog = _catalog()
    name = f"text_cdc_visible_fast_path_{hash_bucket_num}"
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
        hash_bucket_num=hash_bucket_num,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        _write(
            table,
            _batch([(1, "apple pie", "insert"), (2, "banana bread", "insert")]),
        )
        assert _ordered_ids(table, "apple") == [1]
        assert _ordered_ids(table, "banana") == [2]

        # Update row 1, delete row 2 (the tombstone carries the old body) and
        # insert row 3 in separate writes. Each write creates its own file.
        _write(table, _batch([(1, "cherry tart", "update")]))
        _write(table, _batch([(2, "banana bread", "delete")]))
        _write(table, _batch([(3, "apple banana bread", "insert")]))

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

        # Ordered Daft scan uses the same exact-cover proof.
        daft_ordered = (
            table.scan(columns=("id",))
            .options(
                reader_options={
                    "text_search_query": "apple",
                    "text_search_order_by": "true",
                    "text_search_limit": "10",
                }
            )
            .to_daft()
            .collect()
            .to_arrow()
        )
        assert daft_ordered.column("id").to_pylist() == [3]
        _assert_fast_path_used(
            capfd,
            lambda: (
                table.scan(columns=("id",))
                .options(
                    reader_options={
                        "text_search_query": "apple",
                        "text_search_order_by": "true",
                        "text_search_limit": "10",
                    }
                )
                .to_daft()
                .collect()
            ),
        )

        # Sparse CDC writes can omit the text column: the deferred maintenance
        # must still rebuild from all active files so the preserved body stays
        # searchable, and a column-less delete must remove the row from the
        # rebuilt index.
        _write(table, _sparse_batch([(3, "update")]))
        files, _ = table.catalog._client.get_data_files_and_pks_by_table_name(
            table.name, namespace=table.namespace
        )
        assert len(files) >= 5
        assert _ordered_ids(table, "apple") == [3]
        file_after_sparse_update = list(files)
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "apple"))

        _write(table, _sparse_batch([(3, "delete")]))
        files, _ = table.catalog._client.get_data_files_and_pks_by_table_name(
            table.name, namespace=table.namespace
        )
        assert len(files) > len(file_after_sparse_update)
        assert _ordered_ids(table, "apple") == []
        assert _ordered_ids(table, "cherry") == [1]
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "cherry"))

        # Explicit rebuild of a CDC table also produces a CDC-visible split.
        table.build_text_index(rebuild=True)
        assert _ordered_ids(table, "apple") == []
        assert _ordered_ids(table, "cherry") == [1]
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "cherry"))
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


def test_cdc_all_delete_shard_publishes_covered_empty_split(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """A shard whose rebuild has no documents publishes a covered empty split."""
    catalog = _catalog()
    name = "text_cdc_all_delete_recovery"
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
        _write(table, _batch([(1, "apple pie", "insert")]))
        assert _ordered_ids(table, "apple") == [1]

        # Deleting the only row leaves the rebuild empty. The builder still
        # publishes a CDC-covered empty split over the active tombstone file,
        # so the proof is exact (no stale rows) and the fast path is used for
        # an empty result instead of repeatedly rebuilding the shard.
        _write(table, _batch([(1, "apple pie", "delete")]))
        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "apple"))
        assert _ordered_ids(table, "pie") == []
        _assert_fast_path_used(capfd, lambda: _sql_ids(table, "apple"))

        # A later insert replaces the empty split with a visible one.
        _write(table, _batch([(2, "banana bread", "insert")]))
        assert _ordered_ids(table, "banana") == [2]
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "banana"))
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


def test_cdc_incremental_build_rebuilds_only_touched_shards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CDC write rebuilds only the touched bucket from its full active files."""
    from lakesoul.index import build_shard as real_build_shard
    from lakesoul.index import extract_bucket_id

    catalog = _catalog()
    name = "text_cdc_touched_shards"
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
        hash_bucket_num=2,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        _write(
            table,
            _batch(
                [
                    (1, "apple pie", "insert"),
                    (2, "banana bread", "insert"),
                    (3, "cherry tart", "insert"),
                    (4, "date cake", "insert"),
                ]
            ),
        )
        files_before, _ = table.catalog._client.get_data_files_and_pks_by_table_name(
            table.name, namespace=table.namespace
        )
        buckets_before = {extract_bucket_id(path) for path in files_before}
        assert buckets_before == {0, 1}, files_before

        calls: list[dict[str, object]] = []

        def recording_build_shard(
            kind, store_config, file_paths, pk_columns, config, **kwargs
        ):
            calls.append(
                {
                    "kind": kind,
                    "files": list(file_paths),
                    "rebuild": kwargs.get("rebuild"),
                    "cdc_column": kwargs.get("cdc_column"),
                }
            )
            return real_build_shard(
                kind,
                store_config,
                file_paths,
                pk_columns,
                config,
                **kwargs,
            )

        monkeypatch.setattr("lakesoul.index.build_shard", recording_build_shard)
        _write(table, _batch([(5, "elderberry jam", "insert")]))

        files_after, _ = table.catalog._client.get_data_files_and_pks_by_table_name(
            table.name, namespace=table.namespace
        )
        new_files = set(files_after) - set(files_before)
        assert len(new_files) == 1, new_files
        touched_bucket = extract_bucket_id(next(iter(new_files)))
        expected_files = {
            path for path in files_after if extract_bucket_id(path) == touched_bucket
        }
        assert len(expected_files) >= 2, (
            "the touched shard must be rebuilt from all of its active files"
        )
        assert len(calls) == 1, calls
        assert calls[0]["kind"] == "text"
        assert calls[0]["rebuild"] is True
        assert calls[0]["cdc_column"] == "op"
        assert set(calls[0]["files"]) == expected_files
        assert new_files <= set(calls[0]["files"])

        assert set(_ordered_ids(table, "apple")) == {1}
        assert set(_ordered_ids(table, "elderberry")) == {5}
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


def test_cdc_partitioned_text_search_filters_and_recovers(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """Partitioned CDC tables materialise `dt`, prune and survive empty partitions."""
    catalog = _catalog()
    name = "text_cdc_partitioned"
    table_path = f"/tmp/lakesoul_test/{name}"
    try:
        catalog.drop_table(name, if_exists=True)
    except Exception:
        pass
    shutil.rmtree(table_path, ignore_errors=True)
    table = catalog.create_table(
        name,
        path=f"file://{table_path}",
        schema=_partitioned_schema(),
        primary_keys=["id"],
        partition_by=["dt"],
        hash_bucket_num=1,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        _write(
            table,
            _partitioned_batch(
                [
                    (1, "apple pie", "insert", "2026-01-01"),
                    (2, "banana bread", "insert", "2026-01-01"),
                    (3, "apple tart", "insert", "2026-01-02"),
                    (4, "cherry cake", "insert", "2026-01-02"),
                ]
            ),
        )
        assert set(_ordered_ids(table, "apple")) == {1, 3}
        assert set(_sql_ids(table, "apple")) == {1, 3}
        assert sorted(_sql_id_partition_rows(table, "apple")) == [
            (1, "2026-01-01"),
            (3, "2026-01-02"),
        ]
        assert _sql_id_partition_rows(table, "apple", "2026-01-02") == [
            (3, "2026-01-02")
        ]

        # CDC update in one partition, delete in the other, then move row 2
        # across partitions (delete in the old partition + insert in the new).
        _write(
            table,
            _partitioned_batch([(1, "banana split", "update", "2026-01-01")]),
        )
        _write(
            table,
            _partitioned_batch([(3, "apple tart", "delete", "2026-01-02")]),
        )
        _write(
            table,
            _partitioned_batch([(2, "banana bread", "delete", "2026-01-01")]),
        )
        _write(
            table,
            _partitioned_batch([(2, "apple strudel", "insert", "2026-01-02")]),
        )

        assert set(_ordered_ids(table, "apple")) == {2}
        assert set(_ordered_ids(table, "banana")) == {1}
        assert _ordered_ids(table, "tart") == []
        assert sorted(_sql_id_partition_rows(table, "apple")) == [(2, "2026-01-02")]
        assert _sql_id_partition_rows(table, "banana", "2026-01-01") == [
            (1, "2026-01-01")
        ]

        # Python ordered scans keep the exact-cover fast path per partition.
        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "apple"))

        # Delete every remaining row of partition 2026-01-02, then restore it.
        _write(
            table,
            _partitioned_batch(
                [
                    (2, "apple strudel", "delete", "2026-01-02"),
                    (4, "cherry cake", "delete", "2026-01-02"),
                ]
            ),
        )
        assert _ordered_ids(table, "apple") == []
        assert set(_ordered_ids(table, "banana")) == {1}
        assert _sql_id_partition_rows(table, "apple", "2026-01-02") == []
        assert _sql_id_partition_rows(table, "banana", "2026-01-01") == [
            (1, "2026-01-01")
        ]

        _write(
            table,
            _partitioned_batch([(5, "apple crumble", "insert", "2026-01-02")]),
        )
        assert _ordered_ids(table, "apple") == [5]
        assert _sql_id_partition_rows(table, "apple", "2026-01-02") == [
            (5, "2026-01-02")
        ]
        _assert_fast_path_used(capfd, lambda: _ordered_ids(table, "apple"))
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


def test_cdc_daft_deferred_maintenance_rebuilds_visible_text_index() -> None:
    """Daft writes commit data; deferred maintenance rebuilds a CDC-visible index."""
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
        _write_daft(
            table,
            daft.from_arrow(
                _batch([(1, "apple pie", "insert"), (2, "banana bread", "insert")])
            ),
        )
        assert _ordered_ids(table, "apple") == [1]
        _write_daft(table, daft.from_arrow(_batch([(1, "cherry tart", "update")])))
        assert _ordered_ids(table, "apple") == []
        assert _ordered_ids(table, "cherry") == [1]
        assert _ordered_ids(table, "banana") == [2]
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)


@pytest.mark.parametrize("hash_bucket_num", [1, 2])
def test_cdc_ordered_scores_match_verified_projection(
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    hash_bucket_num: int,
) -> None:
    """CDC BM25 scores/order match the verified fallback path.

    A multi-bucket CDC table must score every bucket against the merged live
    statistics, just like SQL; per-bucket local scores would drift.
    """
    catalog = _catalog()
    name = f"text_cdc_score_parity_{hash_bucket_num}"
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
        hash_bucket_num=hash_bucket_num,
        text_index=[{"column": "body", "tokenizer": "default"}],
        properties={
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
    )
    try:
        _write(
            table,
            _batch(
                [
                    (1, "apple banana banana", "insert"),
                    (2, "apple apple banana", "insert"),
                    (3, "apple apple apple", "insert"),
                    (4, "apple apple apple apple", "insert"),
                ]
            ),
        )
        _write(
            table,
            _batch([(1, "apple apple apple apple apple", "update")]),
        )
        _write(
            table,
            _batch([(4, "apple apple apple apple", "delete")]),
        )
        _write(
            table,
            _batch([(5, "apple apple banana", "insert")]),
        )

        table_name = f'"lakesoul"."{NAMESPACE}"."{name}"'
        fast_sql = (
            "SELECT id FROM "
            f"{table_name} WHERE text_match(body, 'apple') "
            "ORDER BY text_score(body, 'apple') DESC LIMIT 10"
        )
        score_sql = (
            "SELECT id, text_score(body, 'apple') AS score "
            f"FROM {table_name} WHERE text_match(body, 'apple') "
            "ORDER BY text_score(body, 'apple') DESC LIMIT 10"
        )
        verified_sql = (
            "SELECT id, body, text_score(body, 'apple') AS score "
            f"FROM {table_name} WHERE text_match(body, 'apple') "
            "ORDER BY text_score(body, 'apple') DESC LIMIT 10"
        )

        monkeypatch.setenv("LAKESOUL_TEXT_SEARCH_PROFILE", "1")

        # Python ordered scan with an explicit score projection qualifies for
        # the exact-cover index-only fast path.
        capfd.readouterr()
        scanned = (
            table.scan(columns=("id", "__lakesoul_text_score"))
            .options(
                reader_options={
                    "text_search_query": "apple",
                    "text_search_order_by": "true",
                    "text_search_limit": "10",
                }
            )
            .to_arrow_table()
        )
        assert "text_index_only" in capfd.readouterr().err
        fast_pairs = [
            (int(doc_id), float(score))
            for doc_id, score in zip(
                scanned.column("id").to_pylist(),
                scanned.column("__lakesoul_text_score").to_pylist(),
                strict=True,
            )
        ]

        # SQL PK-only projection also uses the fast path.
        session = table.catalog.session(reuse=False)
        capfd.readouterr()
        fast_rows = session.sql(fast_sql).to_pylist()
        assert "text_index_only" in capfd.readouterr().err
        assert [int(row["id"]) for row in fast_rows] == [
            doc_id for doc_id, _ in fast_pairs
        ]

        # SQL score projections use global index-only scoring and materialize
        # the top-k current rows (wide-projection hybrid).  The materialized
        # rows and their BM25 scores must match the index-only results, and no
        # bucket may fall back to the exact whole-query scan.
        for sql in (score_sql, verified_sql):
            session = table.catalog.session(reuse=False)
            capfd.readouterr()
            rows = session.sql(sql).to_pylist()
            profile = capfd.readouterr().err
            assert "wide_materialized=true" in profile
            assert "exact_fallback=false" in profile
            pairs = [(int(row["id"]), float(row["score"])) for row in rows]
            assert [doc_id for doc_id, _ in pairs] == [
                doc_id for doc_id, _ in fast_pairs
            ]
            assert [score for _, score in pairs] == pytest.approx(
                [score for _, score in fast_pairs]
            )

        assert {doc_id for doc_id, _ in fast_pairs} == {1, 2, 3, 5}
        assert fast_pairs[0][0] == 1  # highest term frequency + length
        assert [score for _, score in fast_pairs] == sorted(
            (score for _, score in fast_pairs), reverse=True
        )
    finally:
        try:
            catalog.drop_table(name, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(table_path, ignore_errors=True)
