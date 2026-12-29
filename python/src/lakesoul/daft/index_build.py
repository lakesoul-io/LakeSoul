# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

"""Explicit distributed text-index maintenance for Daft.

This module is an explicit maintenance helper, not part of any write path.
Given a table and the files produced by a committed write, configured text
indexes are updated in a distributed manner: the per-bucket write-file
information is materialized as a Daft dataframe (one row per
``(partition_desc, bucket, column)`` shard), repartitioned by shard count, and
a ``@daft.cls`` class-UDF actor pool invokes the generic text builder for each
row. Daft places those rows across its executors, so text builds run in
parallel across shards.

Data writes only commit data; automatic text-index maintenance is deferred to
the unified ``lakesoul index_maintenance`` worker. Vector-index publication is
not part of a write. Use the vector maintenance worker or the explicit vector
build/rebuild APIs.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import daft
from daft import col, cls

from lakesoul.index import (
    build_shard,
    text_cdc_column_from_properties,
    compact_index,
    configured_index_kinds,
    default_object_store_config,
    find_index_kind_spec,
    incremental_build_index,
    shard_build_rows,
    table_index_configs,
)

_LOG = logging.getLogger(__name__)


def _is_lakesoul_table(table: Any) -> bool:
    """Return True if ``table`` is a usable :class:`LakeSoulTable`."""
    return all(
        hasattr(table, name) for name in ("properties", "primary_keys", "catalog")
    )


def build_index_daft(
    table: Any,
    result: Any,
    *,
    cpus: float = 1,
) -> None:
    """Build/update configured text-index shards for a committed write.

    This is an explicit maintenance entry point: a maintenance worker or
    operator invokes it over the files of an already committed write. Data
    writes themselves never call it. Sparse contributions update only text
    indexes for columns physically present in each file. Placeholder tables
    and writes that produced no files are skipped. Vector index publication is
    deferred to the worker or explicit vector build APIs.

    Args:
        table: The :class:`lakesoul.catalog.LakeSoulTable` that was written to.
        result: The :class:`lakesoul.io.WriteResult` produced by the Daft sink.
        cpus: CPU budget per UDF invocation (per shard).

    Raises:
        RuntimeError: If any shard's index build fails.
    """
    if not _is_lakesoul_table(table):
        _LOG.warning(
            "Skipping index maintenance: %s is not a LakeSoul table",
            type(table).__name__,
        )
        return

    kinds = [
        kind
        for kind in configured_index_kinds(table.properties)
        if kind == "text" and find_index_kind_spec(kind) is not None
    ]
    if not kinds:
        return
    file_infos = list(result.files)
    if not file_infos:
        return

    if text_cdc_column_from_properties(getattr(table, "properties", {}) or {}):
        # CDC writes require a full CDC-visible rebuild of each touched shard
        # (delta splits cannot retract deletes/updates). The periodic path is
        # already CDC-aware; run it instead of the distributed delta builders.
        incremental_build_index("text", table=table, file_infos=file_infos)
        return

    store_config_json = json.dumps(
        default_object_store_config(catalog=table.catalog, table=table)
    )
    primary_keys = table.primary_keys
    if not primary_keys:
        # Writes validate nothing about indexes; direct callers get a clear
        # error here instead of an IndexError on primary_keys[0].
        raise ValueError(
            "an index requires an id column: the table has index properties "
            "but no primary key"
        )
    pk_columns = list(primary_keys)

    rows: dict[str, list[Any]] = {
        "file_paths": [],
        "store_config_json": [],
        "pk_columns": [],
        "kind": [],
        "config_json": [],
    }
    touched_columns: list[tuple[str, str, list[str]]] = []
    for kind in kinds:
        for config in table_index_configs(table, kind):
            column = config["column"]
            column_files = [
                file_info
                for file_info in file_infos
                if column in file_info.existing_columns
            ]
            if not column_files:
                continue
            kind_rows, _ = shard_build_rows(
                kind, [config], column_files, store_config_json, pk_columns
            )
            for key in rows:
                rows[key].extend(kind_rows[key])
            touched_columns.append(
                (kind, column, [file_info.partition for file_info in column_files])
            )

    n_shards = len(rows["file_paths"])
    if n_shards == 0:
        return

    df = daft.from_pydict(rows)

    # Distribute one shard per partition so the build UDF can run across
    # multiple executors (a no-op on the native runner; effective on the Ray
    # runner).  The UDF is a @daft.cls whose actor pool size matches the shard
    # count, so Daft can place each shard on a separate worker.
    df = df.into_partitions(max(1, n_shards))

    udf = cls(
        _BuildIndexShard,
        cpus=cpus,
        max_concurrency=max(1, n_shards),
    )
    df = df.with_column(
        "status",
        udf()(
            col("file_paths"),
            col("store_config_json"),
            col("pk_columns"),
            col("kind"),
            col("config_json"),
        ),
    )
    statuses = [row["status"] for row in df.collect().to_pylist()]

    failures = [s for s in statuses if s != "ok"]
    if failures:
        raise RuntimeError(
            f"index build failed for {len(failures)}/{len(statuses)} "
            f"shard(s): {failures[:3]}{'...' if len(failures) > 3 else ''}"
        )

    # Compaction runs in the driver process after the distributed delta
    # builds: only drifted shards rebuild, so the extra work is bounded.
    for kind, column, partitions in touched_columns:
        compact_index(kind, table=table, partitions=partitions, column=column)


class _BuildIndexShard:
    """A per-row Daft class-UDF that builds one text-index shard.

    One invocation (one row = one partition_desc x bucket x text-column shard)
    runs the native text builder. Returned status is ``"ok"`` or an
    ``"error: ..."`` string; any failure raises from :func:`build_index_daft`.
    """

    def __call__(
        self,
        file_paths: Any,
        store_config_json: Any,
        pk_columns: Any,
        kind: Any,
        config_json: Any,
    ) -> str:
        try:
            return build_shard(
                str(kind),
                json.loads(store_config_json),
                list(file_paths),
                [str(column) for column in pk_columns],
                json.loads(config_json),
            )
        except Exception as error:  # noqa: BLE001 - surface as a row status
            return f"error: {error}"


# Kept for external callers using the pre-generic helper name. Vector entries
# are still filtered out by build_index_daft; explicit vector build APIs remain
# separate.
build_vector_index_daft = build_index_daft
