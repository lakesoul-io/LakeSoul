# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contract tests for Python CDC text-maintenance orchestration.

These tests use fakes instead of a live catalog so failures in the Python
scheduling/option layers are isolated from the Rust builder tests:

* the touched-shard scope and per-config/partition failure isolation of
  ``incremental_build_index``;
* forwarding of ``cdc_column`` only when needed, for older native extensions;
* canonical CDC property parsing in the Python scan reader options.
"""

from __future__ import annotations

import json
import sys
import types
from types import SimpleNamespace

import pytest

from lakesoul import index as index_module
from lakesoul import text_index
from lakesoul.catalog import LakeSoulScan
from lakesoul.index import text_cdc_column_from_properties


def _install_old_text_native(
    monkeypatch: pytest.MonkeyPatch, calls: list[tuple[str, dict]]
) -> None:
    """Install a native text module matching the pre-CDC extension signature."""

    def build(
        *,
        store_config,
        file_paths,
        pk_column,
        text_column,
        tokenizer="jieba",
        with_positions=True,
        stored=False,
    ):
        calls.append(
            (
                "build",
                {
                    "store_config": store_config,
                    "file_paths": file_paths,
                    "pk_column": pk_column,
                    "text_column": text_column,
                    "tokenizer": tokenizer,
                    "with_positions": with_positions,
                    "stored": stored,
                },
            )
        )
        return "ok"

    def rebuild(
        *,
        store_config,
        file_paths,
        pk_column,
        text_column,
        tokenizer="jieba",
        with_positions=True,
        stored=False,
    ):
        calls.append(
            (
                "rebuild",
                {
                    "store_config": store_config,
                    "file_paths": file_paths,
                    "pk_column": pk_column,
                    "text_column": text_column,
                    "tokenizer": tokenizer,
                    "with_positions": with_positions,
                    "stored": stored,
                },
            )
        )
        return "ok"

    module = types.ModuleType("lakesoul._lib.text")
    module.build_shard_text_index = build
    module.rebuild_shard_text_index = rebuild
    monkeypatch.setitem(sys.modules, "lakesoul._lib.text", module)


def test_old_native_extension_works_without_cdc_and_rejects_cdc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict]] = []
    _install_old_text_native(monkeypatch, calls)
    args = (
        {"type": "local"},
        ["/tmp/x/part-0_0001.parquet"],
        ["id"],
        {"column": "body", "tokenizer": "default"},
    )

    # Non-CDC builds must not send the keyword an older extension rejects.
    assert text_index._build_shard(*args, False) == "ok"
    assert calls[-1][0] == "build"
    assert "cdc_column" not in calls[-1][1]

    assert text_index._build_shard(*args, True) == "ok"
    assert calls[-1][0] == "rebuild"
    assert "cdc_column" not in calls[-1][1]

    # A CDC build cannot be honoured by an old extension; it must fail loudly
    # rather than silently publishing a split without the CDC proof.
    with pytest.raises(TypeError):
        text_index._build_shard(*args, False, cdc_column="op")
    with pytest.raises(TypeError):
        index_module.build_shard("text", *args, rebuild=False, cdc_column="op")


def test_old_index_spec_falls_back_when_cdc_kwarg_is_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str | None, bool]] = []

    class OldSpec:
        @staticmethod
        def build_shard(
            store_config,
            file_paths,
            pk_columns,
            config,
            rebuild,
            *,
            table_id=None,
        ):
            calls.append(("spec", table_id, rebuild))
            return "ok"

    monkeypatch.setattr(index_module, "index_kind_spec", lambda kind: OldSpec)
    assert (
        index_module.build_shard(
            "text",
            {"type": "local"},
            ["/tmp/x/part-0_0001.parquet"],
            ["id"],
            {"column": "body"},
            table_id="tid",
        )
        == "ok"
    )
    assert calls == [("spec", "tid", False)]


def _fake_table(columns: tuple[str, ...] = ("body", "title")) -> SimpleNamespace:
    return SimpleNamespace(
        name="cdc_table",
        namespace="default",
        table_id="tid",
        primary_keys=["id"],
        properties={
            "lakesoul_cdc_change_column": "op",
            "text_index_columns": json.dumps(
                [{"column": column, "tokenizer": "default"} for column in columns]
            ),
        },
        path="file:///tmp/cdc_table",
        catalog=SimpleNamespace(object_store_options={}),
    )


def _file_infos() -> list[SimpleNamespace]:
    return [
        SimpleNamespace(partition="dt=2026-01-01", path="/tmp/t/part-a_0001.parquet"),
        SimpleNamespace(partition="dt=2026-01-01", path="/tmp/t/part-b_0002.parquet"),
        SimpleNamespace(partition="dt=2026-01-02", path="/tmp/t/part-c_0001.parquet"),
    ]


def test_incremental_cdc_build_isolates_failures_and_limits_buckets(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[tuple[str, str, tuple[int, ...], bool]] = []

    def fake_build_partition_index(kind, **kwargs):
        buckets = tuple(kwargs.get("bucket_ids") or ())
        calls.append(
            (
                kwargs["config"]["column"],
                kwargs["partition_desc"],
                buckets,
                kwargs["rebuild"],
            )
        )
        if (
            kwargs["config"]["column"] == "body"
            and kwargs["partition_desc"] == "dt=2026-01-01"
        ):
            raise RuntimeError("injected partition failure")
        return {"status": "ok", "shards_succeeded": len(buckets)}

    monkeypatch.setattr(
        index_module, "build_partition_index", fake_build_partition_index
    )
    with pytest.raises(
        RuntimeError,
        match=r"CDC text index build failed for 1 config/partition pair.*body.*dt=2026-01-01",
    ):
        index_module.incremental_build_index(
            "text", table=_fake_table(), file_infos=_file_infos()
        )

    # Every config/partition pair was attempted, including pairs after the
    # failure. Only the touched buckets of each partition were requested.
    assert calls == [
        ("body", "dt=2026-01-01", (1, 2), True),
        ("body", "dt=2026-01-02", (1,), True),
        ("title", "dt=2026-01-01", (1, 2), True),
        ("title", "dt=2026-01-02", (1,), True),
    ]
    captured = capsys.readouterr()
    assert "injected partition failure" in captured.out


def test_incremental_cdc_build_aggregates_all_failed_pairs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str]] = []

    def fake_build_partition_index(kind, **kwargs):
        pair = (kwargs["config"]["column"], kwargs["partition_desc"])
        calls.append(pair)
        if pair in {
            ("body", "dt=2026-01-02"),
            ("title", "dt=2026-01-01"),
        }:
            raise RuntimeError(f"failure for {pair[0]} at {pair[1]}")
        return {"status": "ok", "shards_succeeded": 1}

    monkeypatch.setattr(
        index_module, "build_partition_index", fake_build_partition_index
    )
    with pytest.raises(RuntimeError) as exc_info:
        index_module.incremental_build_index(
            "text", table=_fake_table(), file_infos=_file_infos()
        )
    message = str(exc_info.value)
    assert "2 config/partition pair(s)" in message
    assert "body" in message and "dt=2026-01-02" in message
    assert "title" in message and "dt=2026-01-01" in message
    assert len(calls) == 4


def test_incremental_cdc_build_returns_successful_shard_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, str, tuple[int, ...]]] = []

    def fake_build_partition_index(kind, **kwargs):
        buckets = tuple(kwargs.get("bucket_ids") or ())
        calls.append((kwargs["config"]["column"], kwargs["partition_desc"], buckets))
        return {"status": "ok", "shards_succeeded": len(buckets)}

    monkeypatch.setattr(
        index_module, "build_partition_index", fake_build_partition_index
    )
    built = index_module.incremental_build_index(
        "text", table=_fake_table(("body",)), file_infos=_file_infos()
    )
    assert built == 3
    assert calls == [
        ("body", "dt=2026-01-01", (1, 2)),
        ("body", "dt=2026-01-02", (1,)),
    ]


def test_reader_options_use_only_the_canonical_cdc_property() -> None:
    def scan(properties, reader_options=None):
        scan_obj = object.__new__(LakeSoulScan)
        scan_obj._reader_options = dict(reader_options or {})
        scan_obj._table = SimpleNamespace(
            properties=properties,
            _blob_columns_option=lambda: None,
        )
        return scan_obj

    options = scan({"lakesoul_cdc_change_column": "  op  "})._resolved_reader_options()
    assert options["cdc_column"] == "op"

    # Legacy `cdc_change_column` is intentionally ignored: the builder, the
    # SQL planner and maintenance only recognize the canonical property.
    legacy = scan({"cdc_change_column": "op"})._resolved_reader_options()
    assert "cdc_column" not in legacy

    overridden = scan(
        {"lakesoul_cdc_change_column": "op"}, {"cdc_column": "custom"}
    )._resolved_reader_options()
    assert overridden["cdc_column"] == "custom"

    blank = scan({"lakesoul_cdc_change_column": "   "})._resolved_reader_options()
    assert "cdc_column" not in blank


def test_text_cdc_column_parser_is_canonical_and_trims() -> None:
    assert (
        text_cdc_column_from_properties({"lakesoul_cdc_change_column": " op "}) == "op"
    )
    assert text_cdc_column_from_properties({"cdc_change_column": "op"}) is None
    assert (
        text_cdc_column_from_properties('{"lakesoul_cdc_change_column": "op"}') == "op"
    )
    assert text_cdc_column_from_properties({"lakesoul_cdc_change_column": ""}) is None
