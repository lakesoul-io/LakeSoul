# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

"""Fault injection for Python Arrow writes and their post-commit index hooks."""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pyarrow as pa
import pytest

import lakesoul.catalog as catalog_module
from lakesoul import LakeSoulCatalog, LakeSoulTable
from lakesoul import index as index_module
from lakesoul.io import FileInfo, WriteResult
from lakesoul.metadata import TableInfo

_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("vec", pa.list_(pa.float32(), 2)),
        pa.field("body", pa.string()),
    ]
)
_CONFIGS = {"vector": {"column": "vec", "dim": 2}, "text": {"column": "body"}}


@dataclass
class _Write:
    table: LakeSoulTable
    data: pa.Table
    result: WriteResult
    commit: Mock
    build: Mock


def _write(
    monkeypatch: pytest.MonkeyPatch,
    *,
    kinds: tuple[str, ...] = ("vector", "text"),
    columns: tuple[str, ...] = ("id", "vec", "body"),
    properties: dict[str, str] | None = None,
) -> _Write:
    # Keep real write/configuration dispatch. Substitute the native boundaries.
    props = dict(properties or {})
    for kind in kinds:
        key = f"{kind}_index_columns"
        props[key] = json.dumps([_CONFIGS[kind]])
        monkeypatch.setitem(
            index_module._KIND_SPECS,
            kind,
            index_module.IndexKindSpec(
                name=kind,
                property_key=key,
                parse_configs=json.loads,
                validate=Mock(),
                build_shard=Mock(side_effect=AssertionError("unexpected native build")),
            ),
        )
    client = SimpleNamespace(get_partition_and_pk_cols=lambda _: ([], ["id"]))
    catalog = LakeSoulCatalog(_client=client)
    table = LakeSoulTable(
        catalog,
        TableInfo(
            table_id="table-fault-injection",
            table_name="events",
            table_namespace="default",
            table_path="file:///tmp/lakesoul-fault-injection",
            properties=json.dumps(props),
            partitions=";id",
        ),
    )
    monkeypatch.setattr(LakeSoulTable, "schema", property(lambda _: _SCHEMA))
    data = pa.Table.from_pylist(
        [{"id": 7, "vec": [1.0, 2.0], "body": "row"}], schema=_SCHEMA
    ).select(list(columns))
    file = FileInfo("-5", f"{table.path}/part-fixture_0.vortex", 10, columns, 1, {})
    result = WriteResult(files=(file,), partitions={"-5": (file,)}, row_count=1)
    writer = MagicMock()
    writer.__enter__.return_value = writer
    writer.__exit__.return_value = False
    writer.result = result
    monkeypatch.setattr(catalog_module, "Writer", Mock(return_value=writer))
    commit = Mock()
    monkeypatch.setattr(catalog, "_commit_write_result", commit)
    build = Mock(return_value=1)
    monkeypatch.setattr(index_module, "incremental_build_index", build)
    return _Write(table, data, result, commit, build)


def _build_call(write: _Write, kind: str):
    return call(
        kind,
        table=write.table,
        file_infos=list(write.result.files),
        column=_CONFIGS[kind]["column"],
    )


def test_vector_auto_build_failure_preserves_committed_result_and_runs_text(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    write = _write(monkeypatch)
    commit_counts = []

    def build_after_commit(kind, **_kwargs):
        commit_counts.append(write.commit.call_count)
        if kind == "vector":
            raise RuntimeError("captured vector base lost its pin")
        return 1

    write.build.side_effect = build_after_commit
    with caplog.at_level("WARNING", logger=catalog_module.__name__):
        result = write.table.write_arrow(write.data, format="vortex")

    assert result is write.result
    write.commit.assert_called_once_with(write.table, write.result)
    assert commit_counts == [1, 1]
    assert write.build.call_args_list == [
        _build_call(write, "vector"),
        _build_call(write, "text"),
    ]
    assert "Data committed for default.events" in caplog.text
    assert "automatic vector index maintenance failed (RuntimeError)" in caplog.text


def test_vector_config_enumeration_failure_after_commit_runs_text(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    write = _write(monkeypatch)
    load_configs = index_module.table_index_configs

    def configs(table, kind):
        if kind == "vector" and write.commit.called:
            raise ValueError("invalid vector configuration at maintenance time")
        return load_configs(table, kind)

    monkeypatch.setattr(index_module, "table_index_configs", configs)
    with caplog.at_level("WARNING", logger=catalog_module.__name__):
        result = write.table.write_arrow(write.data, format="vortex")

    assert result is write.result
    write.commit.assert_called_once_with(write.table, write.result)
    assert write.build.call_args_list == [_build_call(write, "text")]
    assert "automatic vector index maintenance failed (ValueError)" in caplog.text


def test_native_commit_error_propagates_before_index_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = _write(monkeypatch)
    error = RuntimeError("native commit failed")
    write.commit.side_effect = error

    with pytest.raises(RuntimeError) as raised:
        write.table.write_arrow(write.data, format="vortex")

    assert raised.value is error
    write.commit.assert_called_once_with(write.table, write.result)
    write.build.assert_not_called()


def test_text_auto_build_error_still_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = _write(monkeypatch)
    error = RuntimeError("text build failed")
    write.build.side_effect = [RuntimeError("vector publication failed"), error]

    with pytest.raises(RuntimeError) as raised:
        write.table.write_arrow(write.data, format="vortex")

    assert raised.value is error
    write.commit.assert_called_once_with(write.table, write.result)
    assert write.build.call_args_list == [
        _build_call(write, "vector"),
        _build_call(write, "text"),
    ]


def test_generic_index_kind_enumeration_error_still_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = _write(monkeypatch)
    configured_kinds = index_module.configured_index_kinds
    error = ValueError("invalid shared index properties")

    def kinds(properties):
        if write.commit.called:
            raise error
        return configured_kinds(properties)

    monkeypatch.setattr(index_module, "configured_index_kinds", kinds)
    with pytest.raises(ValueError) as raised:
        write.table.write_arrow(write.data, format="vortex")

    assert raised.value is error
    write.commit.assert_called_once_with(write.table, write.result)
    write.build.assert_not_called()


@pytest.mark.parametrize(
    ("properties", "columns", "expected_kinds"),
    [
        ({"vector_index_maintenance": "Deferred"}, ("id", "vec", "body"), ("text",)),
        ({"index_maintenance": "deferred"}, ("id", "vec", "body"), ("vector", "text")),
        ({}, ("id", "body"), ("text",)),
    ],
    ids=["vector-only-defer", "generic-mode-unchanged", "sparse-vector-column"],
)
def test_auto_build_respects_vector_only_mode_and_physical_columns(
    monkeypatch: pytest.MonkeyPatch,
    properties: dict[str, str],
    columns: tuple[str, ...],
    expected_kinds: tuple[str, ...],
) -> None:
    write = _write(monkeypatch, columns=columns, properties=properties)
    assert write.table.write_arrow(write.data, format="vortex") is write.result
    write.commit.assert_called_once_with(write.table, write.result)
    assert write.build.call_args_list == [
        _build_call(write, kind) for kind in expected_kinds
    ]


def test_manual_vector_build_still_reports_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = _write(
        monkeypatch,
        kinds=("vector",),
        properties={"vector_index_maintenance": "deferred"},
    )
    error = RuntimeError("manual vector build failed")
    build = Mock(side_effect=error)
    monkeypatch.setattr(index_module, "build_table_index", build)

    with pytest.raises(RuntimeError) as raised:
        write.table.build_vector_index(column="vec")

    assert raised.value is error
    build.assert_called_once()
    write.commit.assert_not_called()
