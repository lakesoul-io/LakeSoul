# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""LakeSoul secondary index orchestration (kind-agnostic).

Every index kind (vector, text, ...) shares the same orchestration:

1. the kind declares a :class:`IndexKindSpec` (table property key, config
   parser/validator, per-shard builder) and registers it here,
2. configs are read from the ``{kind}_index_columns`` table property,
3. files are grouped by ``(partition_desc, hash_bucket_id)`` shard,
4. each shard is built by the kind's native builder,
5. explicit builds use ``build_partition_index`` / ``build_table_index``;
   the deferred maintenance worker (or explicit maintenance) uses
   ``incremental_build_index`` for text indexes,
6. after text-index maintenance updates, ``compact_index`` rebuilds shards
   whose delta history outweighs their compacted base back into a single split.

Kind-specific modules (``lakesoul.vector_index``, ``lakesoul.text_index``)
stay thin: they only map configs onto their native builder.
"""

from __future__ import annotations

import collections
import json
import logging
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from .metadata.native_client import NativeMetadataClient

#: Suffix of the table property declaring a kind's configurations.
INDEX_PROPERTY_SUFFIX = "_index_columns"

_LOG = logging.getLogger(__name__)


def mark_vector_index_available(
    table_name: str, namespace: str, available: bool = True
) -> None:
    """Publish whether the table's declared vector index is usable.

    ``vector_index_available`` gates the planner's vector-search pushdown; while
    it is false an ``ORDER BY <distance> LIMIT k`` query is planned as a plain
    scan + sort.  Table creation with a deferred index starts with it false and
    the native post-write maintenance path flips it after building the pending
    shards, but the explicit Python build drivers publish index commits without
    touching the flag, so a freshly built index would never be used.  Publish it
    after a successful build.

    Best-effort: a failure here only logs, because the index commit itself is
    already durable and the planner's fallback (full scan) stays correct.
    """
    try:
        from ._lib.vector import mark_vector_index_available as _mark
    except ImportError:  # pragma: no cover - feature-off build
        return
    try:
        _mark(table_name=table_name, namespace=namespace, available=available)
    except Exception as error:  # noqa: BLE001 - never fail a committed build
        _LOG.warning(
            "built the vector index of '%s.%s' but could not publish "
            "vector_index_available=%s: %s",
            namespace,
            table_name,
            available,
            error,
        )


@dataclass
class ShardInfo:
    """A set of files belonging to one (partition, bucket) shard."""

    partition_desc: str
    bucket_id: int
    file_paths: list[str]
    primary_keys: list[str]


@dataclass(frozen=True)
class IndexKindSpec:
    """Everything the generic drivers need to know about one index kind."""

    #: Kind name, e.g. ``"vector"``; used in option keys and messages.
    name: str
    #: Table property key, e.g. ``"vector_index_columns"``.
    property_key: str
    #: Parse the property value into configuration dicts (native parser).
    parse_configs: Callable[[str], list[dict[str, Any]]]
    #: Validate configurations against a table (schema + primary keys).
    validate: Callable[
        [Sequence[Mapping[str, Any]], pa.Schema, Sequence[str]],
        None,
    ]
    #: Build one shard: ``(store_config, file_paths, pk_columns, config,
    #: rebuild) -> "ok"``; raises on failure.
    build_shard: Callable[
        [Mapping[str, str], list[str], list[str], Mapping[str, Any], bool],
        str,
    ]
    #: Whether a shard should be compacted: ``(store_config, file_paths,
    #: config) -> bool``.  Only kinds with drift semantics provide it; a
    #: ``None`` means the kind has no automatic compaction.
    should_compact: (
        Callable[[Mapping[str, str], list[str], Mapping[str, Any]], bool] | None
    ) = None
    #: Parameters every entry of the property must provide (besides
    #: ``column``), checked before any metadata is created.
    required_params: tuple[str, ...] = ()


_KIND_SPECS: dict[str, IndexKindSpec] = {}


def register_index_kind(spec: IndexKindSpec) -> None:
    """Register the spec of one index kind (called by kind modules)."""
    _KIND_SPECS[spec.name] = spec


def _load_kind(name: str) -> None:
    """Import the module that registers ``name``, if known."""
    if name == "vector":
        import lakesoul.vector_index  # noqa: F401  (registers itself)
    elif name == "text":
        import lakesoul.text_index  # noqa: F401  (registers itself)


def index_kind_spec(name: str) -> IndexKindSpec:
    """Return the spec of ``name``; raises ``ValueError`` when unknown."""
    spec = _KIND_SPECS.get(name)
    if spec is None:
        _load_kind(name)
        spec = _KIND_SPECS.get(name)
    if spec is None:
        raise ValueError(f"unknown index kind: {name!r}")
    return spec


def find_index_kind_spec(name: str) -> IndexKindSpec | None:
    """Like :func:`index_kind_spec`, but ``None`` for unknown kinds."""
    try:
        return index_kind_spec(name)
    except ValueError:
        return None


def configured_index_kinds(properties: Mapping[str, Any]) -> list[str]:
    """Index kinds declared by a table's properties."""
    kinds = []
    for key in properties:
        if key.endswith(INDEX_PROPERTY_SUFFIX):
            kinds.append(key[: -len(INDEX_PROPERTY_SUFFIX)])
    return kinds


def extract_bucket_id(file_path: str) -> int:
    """Extract hash bucket id from a parquet file path.

    File names follow the pattern ``part-{random}_{bucket_id:0>4}.parquet``.
    """
    match = re.search(r".*_(\d+)(?:\..*)?$", file_path)
    if not match:
        raise ValueError(f"Cannot determine bucket id from file name {file_path}")
    return int(match.group(1))


def text_cdc_column_from_properties(properties: Any) -> str | None:
    """Explicit CDC change column for text-index visibility, if any.

    Scope: text-search maintenance only. Only a non-empty
    ``lakesoul_cdc_change_column`` enables the CDC-aware text build. Query-side
    SQL/Python text readers do not synthesize a default change column, so
    ``use_cdc=true`` without an explicit column must not produce a CDC-visible
    text proof for rows the reader would not filter. Other index kinds keep
    their existing CDC handling.
    """
    if isinstance(properties, str):
        try:
            properties = json.loads(properties)
        except (TypeError, ValueError):
            return None
    if not isinstance(properties, Mapping):
        return None
    raw_column = properties.get("lakesoul_cdc_change_column")
    if isinstance(raw_column, str) and raw_column.strip():
        return raw_column.strip()
    return None


def group_files_by_shard(
    client: NativeMetadataClient,
    table_id: str,
    partition_desc: str,
    pk_cols: list[str],
) -> list[ShardInfo]:
    """Query PG for a partition's current data files and group by bucket."""
    partition_infos = client.get_partition_info_by_table_id_and_desc(
        table_id, partition_desc
    )
    if not partition_infos:
        return []

    latest = max(partition_infos, key=lambda p: p.version)
    # The native query applies the snapshot's add/delete file operations, so
    # files removed by table compaction are not handed to index rebuilds.
    bucket_files: dict[int, list[str]] = collections.defaultdict(list)
    for path in client.get_data_files_of_single_partition(latest):
        bucket_files[extract_bucket_id(path)].append(path)

    return [
        ShardInfo(
            partition_desc=partition_desc,
            bucket_id=bid,
            file_paths=paths,
            primary_keys=pk_cols,
        )
        for bid, paths in sorted(bucket_files.items())
    ]


def group_file_infos_by_shard(
    file_infos: Sequence[Any],
) -> dict[tuple[str, int], list[str]]:
    """Group freshly written files by ``(partition_desc, bucket_id)``.

    Files from different range partitions never share a shard: the native
    builder derives the index location from the files' partition directory.
    """
    shards: dict[tuple[str, int], list[str]] = collections.defaultdict(list)
    for file_info in file_infos:
        shards[(file_info.partition, extract_bucket_id(file_info.path))].append(
            file_info.path
        )
    return shards


def parse_index_configs(kind: str, raw: str) -> list[dict[str, Any]]:
    """Parse a ``{kind}_index_columns`` property value via the native parser."""
    return list(index_kind_spec(kind).parse_configs(raw))


def normalize_index_configs(kind: str, value: Any) -> list[dict[str, Any]]:
    """Normalize a user-supplied ``index_configs`` entry into config dicts.

    ``column`` and the kind's required parameters are checked here so a
    mistake is reported before any metadata is created.
    """
    spec = index_kind_spec(kind)
    if isinstance(value, dict):
        items = [value]
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise TypeError(f"{kind}_index must be a dict or a list of dicts")
    required = ("column", *spec.required_params)
    for item in items:
        if not isinstance(item, dict):
            raise TypeError(f"each {kind}_index entry must be a dict")
        missing = [key for key in required if key not in item]
        if missing:
            names = ", ".join(repr(key) for key in required)
            raise ValueError(f"each {kind}_index entry requires {names}")
    return items


def validate_index_configs(
    kind: str,
    configs: Sequence[Mapping[str, Any]],
    schema: pa.Schema,
    primary_keys: Sequence[str],
) -> None:
    """Validate a table can support the configured index (native rules)."""
    if not configs:
        return
    index_kind_spec(kind).validate(configs, schema, primary_keys)


def table_index_configs(table: Any, kind: str) -> list[dict[str, Any]]:
    """Parse a table's ``{kind}_index_columns`` property into config dicts."""
    spec = index_kind_spec(kind)
    raw = dict(table.properties).get(spec.property_key, "")
    if not raw:
        return []
    return list(spec.parse_configs(raw))


def config_for_column(
    configs: Sequence[Mapping[str, Any]],
    column: str | None,
    overrides: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Pick one config entry and apply explicit overrides.

    ``column=None`` selects the first configured entry.  Explicit overrides
    (``dim``/``nlist``/...) take precedence over the property values; a
    column may be built even when it has no property entry as long as the
    overrides carry the required parameters.
    """
    selected: Mapping[str, Any] | None = None
    if column is not None:
        selected = next((c for c in configs if c.get("column") == column), None)
    elif configs:
        selected = configs[0]
    resolved: dict[str, Any] = dict(selected) if selected is not None else {}
    if column is not None:
        resolved["column"] = column
    for key, value in (overrides or {}).items():
        if value is not None:
            resolved[key] = value
    if "column" not in resolved or resolved["column"] is None:
        raise ValueError("index column not specified and not found in table properties")
    return resolved


def default_object_store_config(catalog: Any, table: Any) -> dict:
    """Build the native ``store_config`` dict for a table's index builder."""
    path = table.path
    if path.startswith("file://"):
        return {"type": "local"}
    opts = dict(catalog.object_store_options)
    config: dict = {"type": "s3"}
    # Pass through all fs.s3a.* keys so both the index store (create_s3_store)
    # and the reader (reader_config_builder) get them.
    for key, value in opts.items():
        if key.startswith("fs.s3a."):
            config[key] = value
    # Bucket: prefer explicit config, fall back to path
    if "fs.s3a.bucket" not in config:
        if path.startswith("s3://") or path.startswith("s3a://"):
            rest = path.split("://", 1)[1]
            config["fs.s3a.bucket"] = rest.split("/", 1)[0]
    return config


def _s3_clean_table_path(table_path: str) -> str:
    return table_path.replace("file://", "").replace("s3://", "").replace("s3a://", "")


def build_shard(
    kind: str,
    store_config: Mapping[str, str],
    file_paths: Sequence[str],
    pk_columns: Sequence[str],
    config: Mapping[str, Any],
    *,
    rebuild: bool = False,
    table_id: str | None = None,
    cdc_column: str | None = None,
) -> str:
    """Build one index shard with the kind's native builder."""
    spec = index_kind_spec(kind)
    if kind != "text":
        # Non-text index builders keep their original call contract; the CDC
        # parameter below is text-search-only.
        try:
            return spec.build_shard(
                store_config,
                list(file_paths),
                list(pk_columns),
                config,
                rebuild,
                table_id=table_id,
            )
        except TypeError:
            return spec.build_shard(
                store_config, list(file_paths), list(pk_columns), config, rebuild
            )
    try:
        return spec.build_shard(
            store_config,
            list(file_paths),
            list(pk_columns),
            config,
            rebuild,
            table_id=table_id,
            cdc_column=cdc_column,
        )
    except TypeError:
        # Never drop the CDC column on a retry: a CDC text build that silently
        # loses it would publish an index without the visibility proof.
        if cdc_column is not None:
            raise
        # Compatibility for an older text extension without `cdc_column`.
        try:
            return spec.build_shard(
                store_config,
                list(file_paths),
                list(pk_columns),
                config,
                rebuild,
                table_id=table_id,
            )
        except TypeError:
            return spec.build_shard(
                store_config, list(file_paths), list(pk_columns), config, rebuild
            )


def build_partition_index(
    kind: str,
    *,
    table_name: str,
    namespace: str,
    partition_desc: str,
    config: Mapping[str, Any],
    store_config: Mapping[str, str] | None = None,
    rebuild: bool = False,
    bucket_ids: Sequence[int] | None = None,
) -> dict[str, Any]:
    """Build (or update, or rebuild) one partition's index shards.

    Args:
        kind: Index kind name, e.g. ``"vector"``.
        table_name: LakeSoul table name.
        namespace: LakeSoul namespace.
        partition_desc: Partition descriptor, e.g. ``"range=2024-01-01"``.
        config: Fully resolved configuration of the indexed column.
        store_config: Object-store credentials; ``None`` means local storage.
        rebuild: Rebuild every shard from scratch instead of appending a
            delta update.
        bucket_ids: Restrict the build to these hash buckets of the partition;
            ``None`` builds every bucket. The active file list of each selected
            shard is still read in full, so a touched-shard rebuild does not
            narrow the data snapshot.

    Returns:
        Summary dict with ``status``, ``shards_total``, ``shards_succeeded``,
        ``table_path``, ``column`` and ``partition_desc``.
    """
    store_config = dict(store_config) if store_config else {"type": "local"}
    client = NativeMetadataClient.from_env()
    table_info = client.get_table_info_by_name(table_name, namespace)
    _, pk_cols = client.get_partition_and_pk_cols(table_info)
    if not pk_cols:
        raise ValueError(
            f"Table '{table_name}' has no primary key columns defined. "
            f"A {kind} index requires a primary key."
        )
    pk_columns = list(pk_cols)
    table_path = _s3_clean_table_path(table_info.table_path)
    cdc_column = (
        text_cdc_column_from_properties(table_info.properties)
        if kind == "text"
        else None
    )
    if kind == "text" and cdc_column:
        # A CDC text index must be a single CDC-visible split over all active
        # files; incremental delta builds cannot retract updated/deleted rows.
        rebuild = True

    shards = group_files_by_shard(client, table_info.table_id, partition_desc, pk_cols)
    if bucket_ids is not None:
        wanted_buckets = set(bucket_ids)
        shards = [shard for shard in shards if shard.bucket_id in wanted_buckets]
    if not shards:
        return {
            "status": "ok",
            "shards_total": 0,
            "shards_succeeded": 0,
            "table_path": table_path,
            "column": config["column"],
            "partition_desc": partition_desc,
            "message": "no data files found",
        }

    succeeded = 0
    failed = 0
    for shard in shards:
        try:
            result = build_shard(
                kind,
                store_config,
                shard.file_paths,
                pk_columns,
                config,
                rebuild=rebuild,
                table_id=table_info.table_id,
                cdc_column=cdc_column,
            )
            if result == "ok":
                succeeded += 1
            else:
                failed += 1
        except Exception as error:  # noqa: BLE001 - report per-shard status
            print(
                f"ERROR building {kind} index for partition {partition_desc}: {error}"
            )
            failed += 1

    if failed > 0:
        raise RuntimeError(
            f"{kind} index build failed for {failed}/{len(shards)} shards "
            f"of partition '{partition_desc}'"
        )

    if kind == "vector":
        # The availability flag is table-wide, so it may only become true once
        # every partition has an index.  A single-partition table is fully
        # covered by this build; multi-partition tables are published by
        # ``build_table_index`` after the last partition.
        with_partitions = client.get_all_partition_info(table_info.table_id)
        if len(with_partitions) == 1:
            mark_vector_index_available(table_name, namespace)

    return {
        "status": "ok",
        "shards_total": len(shards),
        "shards_succeeded": succeeded,
        "table_path": table_path,
        "column": config["column"],
        "partition_desc": partition_desc,
    }


def build_table_index(
    kind: str,
    *,
    table_name: str,
    namespace: str,
    configs: Sequence[Mapping[str, Any]],
    store_config: Mapping[str, str] | None = None,
    rebuild: bool = False,
) -> dict[str, Any]:
    """Build (or rebuild) indexes for all partitions of a table.

    ``configs`` is the resolved configuration list (one entry per indexed
    column).
    """
    store_config = dict(store_config) if store_config else {"type": "local"}
    client = NativeMetadataClient.from_env()
    table_info = client.get_table_info_by_name(table_name, namespace)
    partition_infos = client.get_all_partition_info(table_info.table_id)

    if kind == "vector" and rebuild:
        # A full-table vector rebuild uses the proof-publishing rebuild entry:
        # one maintenance publication per shard with an `index_source_snapshot`
        # (protocol 3, including CDC visibility), so the result is immediately
        # usable by proof-gated index-only queries.  Per-partition rebuilds go
        # through the proof-publishing shard builder below; only direct
        # low-level builder calls without a metadata table id remain
        # coverage-only.
        _, pk_columns = client.get_partition_and_pk_cols(table_info)
        if not pk_columns:
            raise ValueError("a vector index requires a table with a primary key")
        from ._lib.vector import rebuild_table_vector_index as _rebuild

        columns = [config["column"] for config in configs]
        _rebuild(store_config, table_info.table_id, list(pk_columns), columns)
        # The Rust rebuild already publishes the availability flag and captures
        # the proof against the resulting table guard.  Calling
        # mark_vector_index_available again would update the properties row
        # after the proof, changing the table guard and making the verified
        # source proof appear stale to the planner.
        return {
            "status": "ok",
            "table_name": table_name,
            "namespace": namespace,
            "columns": columns,
            "partitions_total": len(partition_infos),
            "partitions_processed": len(partition_infos),
            "details": [
                {
                    "status": "ok",
                    "column": column,
                    "partitions_total": len(partition_infos),
                    "partitions_processed": len(partition_infos),
                }
                for column in columns
            ],
        }

    results = []
    for config in configs:
        for pinfo in partition_infos:
            results.append(
                build_partition_index(
                    kind,
                    table_name=table_name,
                    namespace=namespace,
                    partition_desc=pinfo.partition_desc,
                    config=config,
                    store_config=store_config,
                    rebuild=rebuild,
                )
            )

    if kind == "vector" and results:
        mark_vector_index_available(table_name, namespace)

    return {
        "status": "ok",
        "table_name": table_name,
        "columns": [config["column"] for config in configs],
        "partitions_total": len(partition_infos),
        "partitions_processed": sum(
            1 for result in results if result["status"] == "ok"
        ),
        "details": results,
    }


def incremental_build_index(
    kind: str,
    *,
    table: Any,
    file_infos: Sequence[Any],
    column: str | None = None,
) -> int:
    """Build/update configured index shards from committed write files.

    This low-level helper is callable by explicit maintenance code for either
    index kind and is the per-write delta+compaction entry point a maintenance
    worker runs for text indexes. Data writes never call it: writes commit
    data only and index publication is deferred to the unified
    ``lakesoul index_maintenance`` worker or an explicit build API. Normal
    explicit vector API users should use ``table.build_vector_index`` or
    ``table.rebuild_vector_index`` so availability/proof publication semantics
    are preserved.

    Files are grouped by ``(partition_desc, hash_bucket_id)`` and the native
    builder performs a delta update when a commit already exists. Returns the
    number of shards built; raises if any shard fails.
    """
    configs = table_index_configs(table, kind)
    if column is not None:
        configs = [c for c in configs if c.get("column") == column]
    if not configs or not file_infos:
        return 0
    primary_keys = list(table.primary_keys)
    if not primary_keys:
        raise ValueError(
            f"a {kind} index requires an id column: the table has "
            f"{index_kind_spec(kind).property_key} but no primary key"
        )
    pk_columns = list(primary_keys)
    store_config = default_object_store_config(catalog=table.catalog, table=table)
    cdc_column = (
        text_cdc_column_from_properties(getattr(table, "properties", {}) or {})
        if kind == "text"
        else None
    )
    if kind == "text" and cdc_column:
        # CDC writes mark any prior delta split stale (updates/deletes cannot
        # be retracted from old splits). Rebuild only the touched shards of
        # each touched partition from the complete active file set through the
        # CDC-aware builder, which publishes the exact-cover CDC proof. A
        # failing config/partition must not prevent the remaining independent
        # partitions or columns from being maintained; report all failures
        # together after every attempt.
        touched_shards: dict[str, set[int]] = collections.defaultdict(set)
        for file_info in file_infos:
            touched_shards[file_info.partition].add(extract_bucket_id(file_info.path))
        succeeded = 0
        failures: list[str] = []
        for config in configs:
            for partition_desc in sorted(touched_shards):
                try:
                    result = build_partition_index(
                        kind,
                        table_name=table.name,
                        namespace=table.namespace,
                        partition_desc=partition_desc,
                        config=config,
                        store_config=store_config,
                        rebuild=True,
                        bucket_ids=sorted(touched_shards[partition_desc]),
                    )
                    succeeded += int(result.get("shards_succeeded", 0))
                except Exception as error:  # noqa: BLE001 - aggregate all failures
                    failures.append(
                        f"column '{config['column']}', partition "
                        f"'{partition_desc}': {error}"
                    )
                    print(
                        f"ERROR building CDC {kind} index for column "
                        f"'{config['column']}' partition '{partition_desc}': "
                        f"{error}"
                    )
        if failures:
            raise RuntimeError(
                "CDC text index build failed for "
                f"{len(failures)} config/partition pair(s): " + "; ".join(failures)
            )
        return succeeded

    shards = group_file_infos_by_shard(file_infos)

    succeeded = 0
    failed = 0
    for config in configs:
        for (partition_desc, bucket_id), files in sorted(shards.items()):
            try:
                result = build_shard(
                    kind,
                    store_config,
                    sorted(files),
                    pk_columns,
                    config,
                    table_id=getattr(table, "table_id", None),
                )
                if result == "ok":
                    succeeded += 1
                else:
                    failed += 1
                    print(
                        f"ERROR building {kind} index for column "
                        f"'{config['column']}' shard (partition="
                        f"'{partition_desc}', bucket={bucket_id}): {result}"
                    )
            except Exception as error:  # noqa: BLE001 - report per-shard status
                failed += 1
                print(
                    f"ERROR building {kind} index for column "
                    f"'{config['column']}' shard (partition="
                    f"'{partition_desc}', bucket={bucket_id}): {error}"
                )

    if failed > 0:
        total = sum(len(shards) for _ in configs)
        raise RuntimeError(f"{kind} index build failed for {failed}/{total} shard(s)")
    compact_index(
        kind,
        table=table,
        partitions=[file_info.partition for file_info in file_infos],
        column=column,
    )
    if kind == "vector" and succeeded > 0:
        mark_vector_index_available(table.name, table.namespace)
    return succeeded


def compact_index(
    kind: str,
    *,
    table: Any,
    partitions: Sequence[str],
    column: str | None = None,
) -> int:
    """Compact the drifted shards of ``kind`` touched by a data write.

    A shard accumulates one split per delta build; superseded and deleted
    documents stay in the older splits until it is rebuilt from its full
    active file list.  For every ``(partition, bucket)`` shard of the given
    partitions whose delta history outweighs its compacted base (the kind's
    ``should_compact`` hook), the shard is rebuilt into a single split.

    This is a maintenance helper run by the deferred worker (or explicit
    maintenance); no data write calls it.  Best-effort: a failed compaction is
    reported but does not abort the maintenance run, since the stale splits
    stay valid (the reader verifies candidates exactly) and a later pass can
    rebuild the shard.  Returns the number of compacted shards.
    """
    spec = index_kind_spec(kind)
    if spec.should_compact is None:
        return 0
    configs = table_index_configs(table, kind)
    if column is not None:
        configs = [c for c in configs if c.get("column") == column]
    if not configs or not partitions:
        return 0
    client = NativeMetadataClient.from_env()
    table_info = client.get_table_info_by_name(table.name, table.namespace)
    _, pk_cols = client.get_partition_and_pk_cols(table_info)
    if not pk_cols:
        return 0
    pk_columns = list(pk_cols)
    store_config = default_object_store_config(catalog=table.catalog, table=table)
    cdc_column = (
        text_cdc_column_from_properties(table_info.properties)
        if kind == "text"
        else None
    )

    compacted = 0
    for partition_desc in sorted(set(partitions)):
        for shard in group_files_by_shard(
            client, table_info.table_id, partition_desc, pk_cols
        ):
            if not shard.file_paths:
                continue
            for config in configs:
                try:
                    if not spec.should_compact(store_config, shard.file_paths, config):
                        continue
                    result = build_shard(
                        kind,
                        store_config,
                        shard.file_paths,
                        pk_columns,
                        config,
                        rebuild=True,
                        table_id=table_info.table_id,
                        cdc_column=cdc_column,
                    )
                except Exception as error:  # noqa: BLE001 - best effort
                    print(
                        f"ERROR compacting {kind} index for column "
                        f"'{config.get('column')}' shard (partition="
                        f"'{partition_desc}', bucket={shard.bucket_id}): {error}"
                    )
                    continue
                if result == "ok":
                    compacted += 1
                else:
                    print(
                        f"ERROR compacting {kind} index for column "
                        f"'{config.get('column')}' shard (partition="
                        f"'{partition_desc}', bucket={shard.bucket_id}): {result}"
                    )
    return compacted


def rename_summary_key(result: dict[str, Any], key: str) -> dict[str, Any]:
    """Rename the generic ``column``/``columns`` summary keys for one kind.

    Vector callers have always seen ``vector_column``; keep that surface
    while the generic drivers return ``column``.
    """
    if "column" in result:
        result[key] = result.pop("column")
    elif "columns" in result:
        result[key] = result.pop("columns")[0]
    for detail in result.get("details", []):
        if "column" in detail:
            detail[key] = detail.pop("column")
    return result


def shard_build_rows(
    kind: str,
    configs: Sequence[Mapping[str, Any]],
    file_infos: Sequence[Any],
    store_config_json: str,
    pk_columns: Sequence[str],
) -> tuple[dict[str, list[Any]], int]:
    """Materialize per-shard build tasks as dataframe column dicts (Daft).

    One row per ``(partition_desc, bucket, column)`` shard; the distributed
    actor calls :func:`build_shard` with the row's config JSON.
    """
    import json

    shards = group_file_infos_by_shard(file_infos)
    rows: dict[str, list[Any]] = {
        "file_paths": [],
        "store_config_json": [],
        "pk_columns": [],
        "kind": [],
        "config_json": [],
    }
    for partition_desc, bucket_id in sorted(shards):
        files = sorted(shards[(partition_desc, bucket_id)])
        for config in configs:
            rows["file_paths"].append(files)
            rows["store_config_json"].append(store_config_json)
            rows["pk_columns"].append(list(pk_columns))
            rows["kind"].append(kind)
            rows["config_json"].append(json.dumps(dict(config)))
    return rows, len(rows["file_paths"])


__all__ = [
    "IndexKindSpec",
    "ShardInfo",
    "build_partition_index",
    "build_shard",
    "build_table_index",
    "compact_index",
    "config_for_column",
    "configured_index_kinds",
    "default_object_store_config",
    "extract_bucket_id",
    "find_index_kind_spec",
    "group_file_infos_by_shard",
    "group_files_by_shard",
    "incremental_build_index",
    "index_kind_spec",
    "normalize_index_configs",
    "parse_index_configs",
    "register_index_kind",
    "rename_summary_key",
    "shard_build_rows",
    "table_index_configs",
    "validate_index_configs",
]
