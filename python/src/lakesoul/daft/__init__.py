# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

from __future__ import annotations

import importlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal

from lakesoul.io import WriteResult

if TYPE_CHECKING:
    from lakesoul.catalog import LakeSoulScan, LakeSoulTable

__all__ = [
    "LakeSoulCreateTableProperties",
    "LakeSoulDataCatalog",
    "LakeSoulDataSink",
    "LakeSoulDataTable",
    "read_lakesoul",
    "multi_vector_search",
    "text_search",
    "vector_search",
    "write_lakesoul",
]

_INSTALL_MESSAGE = (
    "Daft support requires the optional dependency. "
    "Install it with `pip install lakesoul[daft]` or run "
    "`uv sync --extra daft` from the python package."
)


def read_lakesoul(scan: LakeSoulScan) -> Any:
    """Read a LakeSoul scan as a Daft DataFrame."""
    _require_daft()
    from lakesoul.daft.source import LakeSoulDataSource

    # Daft runs one native reader per bucket; text scoring must use the same
    # query-wide BM25 statistics as SQL and Python's native scan.
    scan_config = scan.to_scan_config(include_text_global_stats=True)
    source = LakeSoulDataSource(
        scan_config,
        columns=scan.columns,
        partition_columns=scan.table.partition_by,
    )
    return source.read()


def write_lakesoul(
    dataframe: Any,
    table: LakeSoulTable,
    *,
    format: Literal["parquet", "vortex", "vortex-compact"] = "vortex-compact",
    batch_size: int = 8192,
    thread_num: int | None = 1,
    max_file_size: int | None = None,
    max_row_group_size: int = 250_000,
    object_store_options: Mapping[str, str] | None = None,
    options: Mapping[str, str] | None = None,
    results_buffer_size: int | Literal["num_cpus"] = "num_cpus",
    auto_build_vector_index: bool = True,
    vector_index_cpus: float = 1,
) -> WriteResult:
    """Write a Daft DataFrame through Daft's distributed DataSink API.

    This call commits data only: automatic text index maintenance is deferred
    to the unified ``lakesoul index_maintenance`` worker (or an explicit build
    API / the distributed ``build_index_daft`` maintenance helper).  Vector
    maintenance is deferred-only: the daft writer does not build the vector
    index; the maintenance worker publishes it later.  No index is built or
    compacted inside the write.

    ``results_buffer_size``, ``auto_build_vector_index`` and
    ``vector_index_cpus`` are kept for source compatibility and are no-ops.
    """
    _require_daft()
    # Kept for source compatibility; native sinks do not collect and writes
    # never trigger index maintenance.
    del results_buffer_size, auto_build_vector_index, vector_index_cpus

    from lakesoul.daft.sink import LakeSoulDataSink

    sink = LakeSoulDataSink(
        table,
        format=format,
        batch_size=batch_size,
        thread_num=thread_num,
        max_file_size=max_file_size,
        max_row_group_size=max_row_group_size,
        object_store_options=object_store_options,
        options=options,
    )
    write_sink = getattr(dataframe, "write_sink", None)
    if write_sink is None:
        raise TypeError("dataframe must be a daft.DataFrame")
    write_sink(sink)
    result = sink.result
    if result is None:
        raise RuntimeError("Daft sink completed without a LakeSoul write result")
    return result


def __getattr__(name: str) -> Any:
    if name in {
        "LakeSoulCreateTableProperties",
        "LakeSoulDataCatalog",
        "LakeSoulDataTable",
    }:
        from lakesoul.daft.catalog import (
            LakeSoulCreateTableProperties,
            LakeSoulDataCatalog,
            LakeSoulDataTable,
        )

        return {
            "LakeSoulCreateTableProperties": LakeSoulCreateTableProperties,
            "LakeSoulDataCatalog": LakeSoulDataCatalog,
            "LakeSoulDataTable": LakeSoulDataTable,
        }[name]
    if name == "LakeSoulDataSink":
        from lakesoul.daft.sink import LakeSoulDataSink

        return LakeSoulDataSink
    if name == "vector_search":
        from lakesoul.daft.search import vector_search

        return vector_search
    if name == "multi_vector_search":
        from lakesoul.daft.search import multi_vector_search

        return multi_vector_search
    if name == "text_search":
        from lakesoul.daft.search import text_search

        return text_search
    raise AttributeError(name)


def _require_daft() -> Any:
    try:
        return importlib.import_module("daft")
    except ImportError as error:
        raise ImportError(_INSTALL_MESSAGE) from error


def _register_daft_dataframe_method() -> None:
    try:
        daft = _require_daft()
    except ImportError:
        return
    dataframe_type = getattr(daft, "DataFrame", None)
    if dataframe_type is not None:
        dataframe_type.write_lakesoul = write_lakesoul


_register_daft_dataframe_method()
