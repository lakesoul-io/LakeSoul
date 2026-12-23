# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

from __future__ import annotations

import datetime as dt
import json
import math
import logging
import numbers
import os
import re
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from lakesoul._lib._utils import _schema_from_metadata_str
from lakesoul._write import normalize_write_data, validate_write_schema
from lakesoul.exceptions import AlreadyExistsError
from lakesoul.io import FileInfo, IOConfig, Writer, WriteResult, merge_blob_option
from lakesoul.metadata import (
    NativeMetadataClient,
    PostgresMetadataConfig,
    TableInfo,
    TableNotFoundError,
)

from . import index as _index
from .adapters import OutputFormat, convert
from .session import BatchSearchResult, LakeSoulQueryError, LakeSoulSession
from .vacuum import maybe_vacuum_after_commit

if TYPE_CHECKING:
    from lakesoul._lib.vector import VectorIndexConfig

_LOG = logging.getLogger(__name__)

DEFAULT_SCAN_BATCH_SIZE: int = 2**10
#: Reserved output column carrying the per-row BM25 score when the scan
#: requests ``text_search_scores=true``.
TEXT_SEARCH_SCORE_COLUMN = "__lakesoul_text_score"
#: Reserved output column carrying the per-row index distance when the scan
#: requests ``vector_search_order_by=true``.
VECTOR_DISTANCE_COLUMN = "__lakesoul_vector_distance"


def _validate_int_option(name: str, value: Any, *, minimum: int | None = None) -> None:
    """Reject non-integer / out-of-range integer search options early."""
    if value is None:
        return
    # ``numbers.Integral`` accepts the integer types users commonly get from
    # NumPy/pandas while still rejecting floats, strings and bools.
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise TypeError(f"{name} must be an integer, got {value!r}")
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")


PhysicalFormat = Literal["parquet", "vortex", "vortex-compact"]
#: Table properties that tune the Vortex layout of the columns declared in
#: ``vector_index_columns``.  Other columns keep the Vortex writer defaults.
VECTOR_LAYOUT_PROPERTIES = (
    "vortex_row_block_size",
    "vortex_data_block_target_bytes",
)
_VECTOR_LAYOUT_WRITER_OPTIONS = {
    "vortex_row_block_size": "vortex_vector_row_block_size",
    "vortex_data_block_target_bytes": "vortex_vector_data_block_target_bytes",
}
_DEFAULT_VECTOR_LAYOUT = {
    "vortex_row_block_size": "1024",
    "vortex_data_block_target_bytes": "131072",
}


def _has_vector_columns(properties: Mapping[str, Any]) -> bool:
    raw = properties.get("vector_index_columns")
    if not raw:
        return False
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return False
    return bool(raw)


def _apply_vector_layout_defaults(properties: dict[str, Any]) -> None:
    """Default the Vortex layout of vector columns, preserving explicit values."""
    if not _has_vector_columns(properties):
        return
    for key, value in _DEFAULT_VECTOR_LAYOUT.items():
        properties.setdefault(key, value)


def _validate_vector_layout(properties: Mapping[str, Any]) -> None:
    for key in VECTOR_LAYOUT_PROPERTIES:
        if key not in properties:
            continue
        try:
            value = int(str(properties[key]))
        except (TypeError, ValueError) as error:
            raise ValueError(f"{key} must be a positive integer") from error
        if value <= 0:
            raise ValueError(f"{key} must be a positive integer")


def _vector_layout_write_options(
    properties: Mapping[str, Any], options: Mapping[str, str] | None
) -> dict[str, str]:
    merged = {
        writer_key: str(properties[property_key])
        for property_key, writer_key in _VECTOR_LAYOUT_WRITER_OPTIONS.items()
        if property_key in properties
    }
    merged.update(dict(options or {}))
    return merged


_ASCII_LOWER_TRANS = str.maketrans(
    {chr(code): chr(code + 32) for code in range(ord("A"), ord("Z") + 1)}
)


@dataclass(frozen=True, slots=True)
class TableWriteConfig:
    table_name: str
    namespace: str
    path: str
    schema: pa.Schema
    primary_keys: tuple[str, ...]
    partition_by: tuple[str, ...]
    hash_bucket_num: int
    format: PhysicalFormat
    vector_columns: tuple[str, ...] = ()
    blob_columns: str | None = None


#: Sibling table suffix and schema for sample manifests.
MANIFEST_TABLE_SUFFIX = "__manifests"
MANIFEST_SCHEMA = pa.schema(
    [
        pa.field("manifest", pa.string(), nullable=False),
        pa.field("snapshot_id", pa.int64(), nullable=False),
        pa.field("episode_id", pa.string(), nullable=False),
        pa.field("anchor", pa.int64(), nullable=False),
        pa.field("rank", pa.int64(), nullable=False),
        pa.field("params", pa.string(), nullable=False),
        pa.field("created_at", pa.int64(), nullable=False),
    ]
)
_MANIFEST_NAME = re.compile(r"^[A-Za-z0-9_.-]+$")


@dataclass(frozen=True, slots=True)
class ManifestInfo:
    """Summary of one sample manifest."""

    manifest: str
    snapshot_id: int
    rows: int
    created_at: int


def _validate_manifest_name(manifest: str) -> str:
    if not manifest or not _MANIFEST_NAME.match(manifest):
        raise ValueError(
            "manifest names may only contain letters, digits, '_', '-' and '.', "
            f"got {manifest!r}"
        )
    return manifest


def _manifest_rows(
    manifest: str,
    samples: pa.Table,
    snapshot_id: int,
    *,
    order_by: str,
    episode_column: str,
    params: Mapping[str, Any] | None,
) -> pa.Table:
    """Normalize the caller's sample table into ``MANIFEST_SCHEMA`` rows."""
    if not isinstance(samples, pa.Table):
        raise TypeError(
            f"samples must be a pyarrow.Table, got {type(samples).__name__}"
        )
    missing = [
        column
        for column in (episode_column, "anchor")
        if column not in samples.column_names
    ]
    if missing:
        raise ValueError(
            f"samples must contain {episode_column!r} and 'anchor', missing {missing}"
        )
    anchor = samples.column("anchor")
    if not (pa.types.is_integer(anchor.type)):
        raise ValueError(
            f"anchor must be an integer column ({order_by!r} values), got {anchor.type}"
        )
    anchor = pc.cast(anchor, pa.int64())
    episode = pc.cast(samples.column(episode_column), pa.string())
    if samples.num_rows == 0:
        raise ValueError("samples must not be empty")
    if "rank" in samples.column_names:
        rank = samples.column("rank")
        if not pa.types.is_integer(rank.type):
            raise ValueError(f"rank must be an integer column, got {rank.type}")
        rank = pc.cast(rank, pa.int64())
    else:
        rank = pa.array(range(samples.num_rows), type=pa.int64())
    if len(set(rank.to_pylist())) != samples.num_rows:
        raise ValueError("rank values must be unique")
    pairs = list(zip(episode.to_pylist(), anchor.to_pylist()))
    if len(set(pairs)) != len(pairs):
        raise ValueError("samples contain duplicate (episode_id, anchor) pairs")

    merged = {
        "schema_version": 1,
        "order_by": order_by,
        "episode_column": episode_column,
        "description": manifest,
    }
    for key, value in (params or {}).items():
        if key != "schema_version":
            merged[key] = value
    now = int(dt.datetime.now(dt.timezone.utc).timestamp() * 1000)
    rows = samples.num_rows
    return pa.table(
        {
            "manifest": pa.array([manifest] * rows, type=pa.string()),
            "snapshot_id": pa.array([snapshot_id] * rows, type=pa.int64()),
            "episode_id": episode,
            "anchor": anchor,
            "rank": rank,
            "params": pa.array(
                [json.dumps(merged, separators=(",", ":"))] * rows, type=pa.string()
            ),
            "created_at": pa.array([now] * rows, type=pa.int64()),
        },
        schema=MANIFEST_SCHEMA,
    )


class LakeSoulCatalog:
    """Main Python entry point for LakeSoul metadata and table IO."""

    def __init__(
        self,
        metadata_config: PostgresMetadataConfig | None = None,
        *,
        pg_url: str | None = None,
        pg_username: str | None = None,
        pg_password: str | None = None,
        pg_secondary_url: str | None = None,
        max_retry: int = 3,
        namespace: str = "default",
        object_store_options: Mapping[str, str] | None = None,
        warehouse_prefix: str | None = None,
        _client: Any | None = None,
    ) -> None:
        if not namespace:
            raise ValueError("namespace must not be empty")

        if _client is not None:
            client = _client
        elif metadata_config is None:
            if pg_url is None or pg_username is None or pg_password is None:
                client = NativeMetadataClient.from_env()
            else:
                metadata_config = PostgresMetadataConfig(
                    url=pg_url,
                    username=pg_username,
                    password=pg_password,
                    secondary_url=pg_secondary_url,
                    max_retry=max_retry,
                )
                client = NativeMetadataClient(
                    metadata_config.primary_config(),
                    metadata_config.secondary_config(),
                    metadata_config.max_retry,
                )
        else:
            client = NativeMetadataClient(
                metadata_config.primary_config(),
                metadata_config.secondary_config(),
                metadata_config.max_retry,
            )

        self._client = client
        # The native query session takes the same connection string; `None`
        # means "use the LAKESOUL_* environment variables".
        self._metadata_config: str | None = (
            metadata_config.primary_config() if metadata_config is not None else None
        )
        self._session: LakeSoulSession | None = None
        self._namespace = namespace
        self._object_store_options = MappingProxyType(
            _validate_string_mapping("object_store_options", object_store_options or {})
        )
        if warehouse_prefix is not None and not isinstance(warehouse_prefix, str):
            raise TypeError("warehouse_prefix must be a string or None")
        self._warehouse_prefix = warehouse_prefix

    @classmethod
    def from_env(
        cls,
        *,
        namespace: str = "default",
        object_store_options: Mapping[str, str] | None = None,
        warehouse_prefix: str | None = None,
    ) -> LakeSoulCatalog:
        return cls(
            namespace=namespace,
            object_store_options=object_store_options,
            warehouse_prefix=warehouse_prefix,
            _client=NativeMetadataClient.from_env(),
        )

    def session(self, *, reuse: bool = True, **kwargs: Any) -> LakeSoulSession:
        """Return a :class:`LakeSoulSession` over this catalog's connection.

        The session is a read-only DataFusion engine that runs lakehouse SQL and
        all vector-search entry points (``LakeSoulTable.search`` uses it).  It
        is created once and reused by default: the metadata, index and block
        caches stay warm across queries.

        Args:
            reuse: Return the catalog's cached session instead of a new one.
            **kwargs: Forwarded to :class:`LakeSoulSession` (``vector_search``,
                ``target_partitions``, ``object_store_options``, ...).
        """
        if reuse and self._session is not None and not kwargs:
            return self._session
        user_kwargs = dict(kwargs)
        # The catalog's object-store options must reach the query session as
        # well: otherwise S3/HDFS tables are writable but not searchable (the
        # session only registers `file://`).  An explicit per-session mapping
        # still wins.
        session_options = user_kwargs.pop("object_store_options", None)
        if session_options is None:
            session_options = dict(self._object_store_options)
        if session_options:
            user_kwargs["object_store_options"] = session_options
        if "warehouse_prefix" not in user_kwargs and self._warehouse_prefix is not None:
            user_kwargs["warehouse_prefix"] = self._warehouse_prefix
        metadata_config = user_kwargs.pop("metadata_config", self._metadata_config)
        session = LakeSoulSession(metadata_config=metadata_config, **user_kwargs)
        if reuse and not kwargs:
            self._session = session
        return session

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def object_store_options(self) -> Mapping[str, str]:
        return self._object_store_options

    def list_namespaces(self) -> tuple[str, ...]:
        return self._client.list_namespaces()

    def list_tables(self, namespace: str | None = None) -> tuple[str, ...]:
        return self._client.list_tables(self._resolve_namespace(namespace))

    def table(self, name: str, namespace: str | None = None) -> LakeSoulTable:
        """Load a table.

        Raises:
            TableNotFoundError: If the table does not exist.
            MetadataError: If the metadata operation fails.
        """
        namespace = self._resolve_namespace(namespace)
        table_info = self._client.get_table_info_by_name(
            _case_fold_identifier(name),
            namespace,
        )
        return LakeSoulTable(self, table_info)

    def scan(
        self,
        name: str,
        *,
        namespace: str | None = None,
        partitions: Mapping[str, str] | None = None,
        columns: Sequence[str] | str | None = None,
        filter: ds.Expression | None = None,
        batch_size: int = DEFAULT_SCAN_BATCH_SIZE,
        thread_count: int = 1,
        rank: int | None = None,
        world_size: int | None = None,
        retain_partition_columns: bool = False,
        object_store_options: Mapping[str, str] | None = None,
    ) -> LakeSoulScan:
        _validate_scan_runtime_options(
            batch_size=batch_size,
            thread_count=thread_count,
            rank=rank,
            world_size=world_size,
        )
        return self.table(name, namespace).scan(
            partitions=partitions,
            columns=columns,
            filter=filter,
            batch_size=batch_size,
            thread_count=thread_count,
            rank=rank,
            world_size=world_size,
            retain_partition_columns=retain_partition_columns,
            object_store_options=object_store_options,
        )

    def dataset(
        self,
        name: str,
        *,
        namespace: str | None = None,
        partitions: Mapping[str, str] | None = None,
        batch_size: int = DEFAULT_SCAN_BATCH_SIZE,
        thread_count: int = 1,
        rank: int | None = None,
        world_size: int | None = None,
        retain_partition_columns: bool = False,
        object_store_options: Mapping[str, str] | None = None,
    ) -> ds.Dataset:
        return self.scan(
            name,
            namespace=namespace,
            partitions=partitions,
            batch_size=batch_size,
            thread_count=thread_count,
            rank=rank,
            world_size=world_size,
            retain_partition_columns=retain_partition_columns,
            object_store_options=object_store_options,
        ).to_arrow_dataset()

    def search(
        self,
        name: str,
        query: Sequence[float],
        *,
        namespace: str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Vector search on a named table (see :meth:`LakeSoulTable.search`)."""
        return self.table(name, namespace).search(query, **kwargs)

    def search_batch(
        self,
        name: str,
        queries: Sequence[Sequence[float]],
        *,
        namespace: str | None = None,
        **kwargs: Any,
    ) -> BatchSearchResult:
        """Batch vector search on a named table.

        See :meth:`LakeSoulTable.search_batch`.
        """
        return self.table(name, namespace).search_batch(queries, **kwargs)

    def create_table(
        self,
        name: str,
        *,
        path: str | Path,
        schema: pa.Schema,
        namespace: str | None = None,
        partition_by: Sequence[str] = (),
        primary_keys: Sequence[str] = (),
        hash_bucket_num: int | None = None,
        properties: Mapping[str, str] | None = None,
        vector_index: Any | None = None,
        text_index: Any | None = None,
        index_configs: Mapping[str, Any] | None = None,
        domain: str = "public",
    ) -> LakeSoulTable:
        """Create and load a table.

        ``index_configs`` (optional) maps an index kind (``"vector"``,
        ``"text"``, ...) to one or more column configurations; each kind is
        stored in its ``{kind}_index_columns`` table property as JSON.
        ``vector_index`` and ``text_index`` are the kind short-hands for
        ``index_configs={"vector": ...}`` and ``index_configs={"text": ...}``.
        Each vector entry must have ``column`` and ``dim``; ``nlist``/
        ``total_bits``/``metric``/``rotator_type``/``seed``/
        ``use_faster_config`` default if omitted.  Each text entry must have
        ``column``; ``tokenizer``/``with_positions``/``stored`` default if
        omitted, and ``rebuild_mode``/``max_delta_ratio`` control the
        automatic compaction of the text index (defaults ``"auto"``/``1.0``).
        Vector indexes are maintained by the deferred worker (writes only
        commit data); text indexes are updated by ``write_arrow`` unless the
        generic ``index_maintenance`` property defers them.  An index requires
        an Int64/UInt64
        ``primary_keys`` column; vector columns must be Float32 with a
        matching dimension, text columns must be Utf8.  The configuration is
        validated here, before any metadata is created.

        Raises:
            AlreadyExistsError: If the table already exists.
            NamespaceNotFoundError: If the namespace does not exist.
            MetadataError: If the metadata operation fails.
        """
        if not isinstance(schema, pa.Schema):
            raise TypeError("schema must be a pyarrow.Schema")
        table_name = _case_fold_identifier(name)
        normalized_schema = _case_fold_schema(schema)
        normalized_partition_by = _case_fold_columns("partition_by", partition_by)
        normalized_primary_keys = _case_fold_columns("primary_keys", primary_keys)
        _validate_columns("partition_by", normalized_partition_by, normalized_schema)
        _validate_columns("primary_keys", normalized_primary_keys, normalized_schema)
        normalized_schema = _make_primary_keys_non_nullable(
            normalized_schema,
            normalized_primary_keys,
        )
        if hash_bucket_num is not None:
            _validate_hash_bucket_num(hash_bucket_num)

        props = dict(properties or {})
        if "blob_columns" in props:
            _validate_blob_columns_property(props["blob_columns"], normalized_schema)
        requested: dict[str, Any] = dict(index_configs or {})
        if vector_index is not None:
            requested["vector"] = vector_index
        if text_index is not None:
            requested["text"] = text_index
        for kind, value in requested.items():
            spec = _index.index_kind_spec(kind)
            configs = _index.normalize_index_configs(kind, value)
            # Table names, column names and partition/primary-key columns are
            # case-folded before the schema is stored.  Fold the indexed
            # column names the same way so a mixed-case schema field does not
            # fail validation as "column not found".
            folded_configs = []
            for config in configs:
                config = dict(config)
                config["column"] = _case_fold_identifier(config["column"])
                folded_configs.append(config)
            props[spec.property_key] = json.dumps(folded_configs)
        _apply_vector_layout_defaults(props)
        _validate_vector_layout(props)
        if hash_bucket_num is not None:
            props["hashBucketNum"] = str(hash_bucket_num)
        elif normalized_primary_keys and "hashBucketNum" not in props:
            props["hashBucketNum"] = "4"

        # Vector indexes are maintained automatically by the unified background
        # worker. No deferred/balanced property is required; declaring the index
        # is enough unless the table explicitly opts out with
        # index_maintenance=off. The legacy vector policy properties are gone.
        if "vector_index_columns" in props:
            for legacy in (
                "vector_index_maintenance",
                "vector_maintenance_mode",
                "vector_maintenance",
            ):
                if legacy in props:
                    raise ValueError(
                        f"{legacy} was removed; vector indexes are maintained "
                        "automatically unless index_maintenance='off'"
                    )

        # A declaration starts without an index. Mark it explicitly unavailable
        # so the planner cannot push an ORDER BY/ANN plan into a shard that has
        # not published its source proof yet; the worker or an explicit build
        # publishes vector_index_available=true after commit.
        if "vector_index_columns" in props and "vector_index_available" not in props:
            props["vector_index_available"] = False

        # Fail before creating any metadata: every configured index is
        # validated against the schema and the primary keys.
        for kind in _index.configured_index_kinds(props):
            spec = _index.find_index_kind_spec(kind)
            if spec is None:
                if kind in requested:
                    raise ValueError(f"unknown index kind: {kind!r}")
                continue
            raw = props.get(spec.property_key)
            if raw:
                _index.validate_index_configs(
                    kind,
                    _index.parse_index_configs(kind, raw),
                    normalized_schema,
                    normalized_primary_keys,
                )

        namespace = self._resolve_namespace(namespace)
        self._client.create_table(
            table_name,
            namespace=namespace,
            table_path=path,
            table_schema=normalized_schema,
            properties=props,
            partitions={
                "range": list(normalized_partition_by),
                "hash": list(normalized_primary_keys),
            },
            domain=domain,
        )
        return self.table(table_name, namespace)

    def create_snapshot(
        self,
        table: str | LakeSoulTable,
        description: str | None = None,
    ) -> int:
        """Freeze the current table state and return the new snapshot id."""
        handle = self._resolve_table(table)
        info = self._client.create_snapshot(
            handle.name,
            description or "",
            namespace=handle.namespace,
        )
        return info.snapshot_id

    def create_tag(
        self,
        table: str | LakeSoulTable,
        tag: str,
        snapshot: int | None = None,
        as_of: int | None = None,
    ) -> int:
        """Tag a snapshot, freezing one first when needed.

        ``snapshot`` tags an existing version. Without it, a new snapshot is
        frozen and tagged in the same call; ``as_of`` (Unix milliseconds)
        freezes the state committed at or before that instant instead of the
        current state. ``snapshot`` and ``as_of`` are mutually exclusive.
        """
        if snapshot is not None and as_of is not None:
            raise ValueError("snapshot and as_of are mutually exclusive")
        handle = self._resolve_table(table)
        snapshot_id = snapshot
        if snapshot_id is None:
            # Keep the old call shape when as_of is omitted so lightweight
            # metadata-client doubles in tests still work.
            if as_of is None:
                snapshot_id = self._client.create_snapshot(
                    handle.name, "", namespace=handle.namespace
                ).snapshot_id
            else:
                snapshot_id = self._client.create_snapshot(
                    handle.name, "", namespace=handle.namespace, as_of_ms=as_of
                ).snapshot_id
        info = self._client.create_tag(
            handle.name,
            tag,
            snapshot_id,
            namespace=handle.namespace,
        )
        return info.snapshot_id

    def list_snapshots(self, table: str | LakeSoulTable) -> list[Any]:
        handle = self._resolve_table(table)
        return list(
            self._client.list_snapshots(handle.name, namespace=handle.namespace)
        )

    def list_tags(self, table: str | LakeSoulTable) -> list[Any]:
        handle = self._resolve_table(table)
        return list(self._client.list_tags(handle.name, namespace=handle.namespace))

    def drop_tag(self, table: str | LakeSoulTable, tag: str) -> bool:
        handle = self._resolve_table(table)
        return self._client.drop_tag(
            handle.name,
            tag,
            namespace=handle.namespace,
        )

    def drop_snapshot(self, table: str | LakeSoulTable, snapshot: int) -> bool:
        """Drop a snapshot; refuses while a tag or manifest still points at it."""
        handle = self._resolve_table(table)
        for tag_info in self.list_tags(handle):
            if tag_info.snapshot_id == int(snapshot):
                raise ValueError(
                    f"snapshot {snapshot} is tagged as {tag_info.tag!r}; "
                    "drop the tag first"
                )
        manifests = self._manifest_refs(handle, int(snapshot))
        if manifests:
            raise ValueError(
                f"snapshot {snapshot} is referenced by manifest(s) {manifests}; "
                "drop them first"
            )
        return self._client.drop_snapshot(
            handle.name,
            snapshot,
            namespace=handle.namespace,
        )

    def create_manifest(
        self,
        table: str | LakeSoulTable,
        manifest: str,
        samples: pa.Table,
        *,
        snapshot: int | None = None,
        params: Mapping[str, Any] | None = None,
        order_by: str = "frame_index",
        episode_column: str = "episode_id",
        overwrite: bool = False,
    ) -> ManifestInfo:
        """Persist a sample manifest bound to a snapshot of ``table``.

        ``samples`` contains ``episode_id`` and ``anchor`` (the ``order_by``
        column value) columns, optionally ``rank``; a snapshot is created when
        none is given so the manifest stays reproducible across later writes.
        """
        handle = self._resolve_table(table)
        manifest = _validate_manifest_name(manifest)
        if overwrite:
            self.drop_manifest(handle, manifest)
        if snapshot is None:
            snapshot_id = self.create_snapshot(handle, f"manifest:{manifest}")
        else:
            snapshot_id = int(snapshot)
            if not list(self._client.list_snapshot_commits(handle.id, snapshot_id)):
                raise ValueError(
                    f"unknown snapshot {snapshot_id} on table {handle.name!r}"
                )
        manifest_table = self._manifest_table(handle, create=True)
        rows = _manifest_rows(
            manifest,
            samples,
            snapshot_id,
            order_by=order_by,
            episode_column=episode_column,
            params=params,
        )
        manifest_table.write_arrow(rows, format="parquet")
        return ManifestInfo(
            manifest=manifest,
            snapshot_id=snapshot_id,
            rows=rows.num_rows,
            created_at=int(rows.column("created_at")[0].as_py()),
        )

    def list_manifests(self, table: str | LakeSoulTable) -> list[ManifestInfo]:
        """Summarize the manifests of a table (name, snapshot, rows, created_at)."""
        handle = self._resolve_table(table)
        data = self._manifest_rows_of(handle)
        if data is None or data.num_rows == 0:
            return []
        summaries: dict[str, tuple[int, int, int]] = {}
        for manifest, snapshot_id, created_at in zip(
            data.column("manifest").to_pylist(),
            data.column("snapshot_id").to_pylist(),
            data.column("created_at").to_pylist(),
        ):
            rows, current_snapshot, current_created = summaries.get(
                manifest, (0, int(snapshot_id), 0)
            )
            summaries[manifest] = (
                rows + 1,
                current_snapshot,
                max(current_created, int(created_at)),
            )
        return [
            ManifestInfo(name, snapshot_id, rows, created_at)
            for name, (rows, snapshot_id, created_at) in sorted(summaries.items())
        ]

    def read_manifest(self, table: str | LakeSoulTable, manifest: str) -> pa.Table:
        """Return the rows of one manifest."""
        handle = self._resolve_table(table)
        manifest = _validate_manifest_name(manifest)
        data = self._manifest_rows_of(handle)
        if data is None:
            raise ValueError(f"table {handle.name!r} has no manifests")
        selected = data.filter(pc.equal(data.column("manifest"), manifest))
        if selected.num_rows == 0:
            raise ValueError(f"unknown manifest {manifest!r} on table {handle.name!r}")
        return selected

    def drop_manifest(self, table: str | LakeSoulTable, manifest: str) -> bool:
        """Remove one manifest and rewrite the sibling table without it."""
        handle = self._resolve_table(table)
        manifest = _validate_manifest_name(manifest)
        data = self._manifest_rows_of(handle)
        if data is None or data.num_rows == 0:
            return False
        keep = data.filter(pc.not_equal(data.column("manifest"), manifest))
        if keep.num_rows == data.num_rows:
            return False
        manifest_name = f"{handle.name}{MANIFEST_TABLE_SUFFIX}"
        path = self._manifest_path(handle)
        self.drop_table(manifest_name, namespace=handle.namespace, if_exists=True)
        manifest_table = self.create_table(
            manifest_name,
            path=path,
            schema=MANIFEST_SCHEMA,
            namespace=handle.namespace,
            partition_by=("manifest",),
        )
        if keep.num_rows:
            manifest_table.write_arrow(keep, format="parquet")
        return True

    def _manifest_path(self, handle: LakeSoulTable) -> str:
        return f"{handle.path.rstrip('/')}{MANIFEST_TABLE_SUFFIX}"

    def _manifest_table(
        self, handle: LakeSoulTable, *, create: bool
    ) -> LakeSoulTable | None:
        name = f"{handle.name}{MANIFEST_TABLE_SUFFIX}"
        try:
            return self.table(name, namespace=handle.namespace)
        except TableNotFoundError:
            if not create:
                return None
        try:
            return self.create_table(
                name,
                path=self._manifest_path(handle),
                schema=MANIFEST_SCHEMA,
                namespace=handle.namespace,
                partition_by=("manifest",),
            )
        except AlreadyExistsError:
            return self.table(name, namespace=handle.namespace)

    def _manifest_rows_of(self, handle: LakeSoulTable) -> pa.Table | None:
        manifest_table = self._manifest_table(handle, create=False)
        if manifest_table is None:
            return None
        return manifest_table.scan().to_arrow_table()

    def _manifest_refs(self, handle: LakeSoulTable, snapshot: int) -> list[str]:
        data = self._manifest_rows_of(handle)
        if data is None or data.num_rows == 0:
            return []
        mask = pc.equal(data.column("snapshot_id"), pa.scalar(snapshot))
        return sorted(set(data.filter(mask).column("manifest").to_pylist()))

    def purge(
        self,
        table: str | LakeSoulTable,
        *,
        older_than: dt.timedelta | int = dt.timedelta(days=1),
        dry_run: bool = True,
    ) -> Any:
        """Delete unpinned versions/files older than the grace period.

        Versions kept alive by a snapshot or tag, and the latest version of
        every partition, are never touched. Blob packs follow their data file.
        """
        from lakesoul.purge import purge_table

        return purge_table(
            self,
            self._resolve_table(table),
            older_than=older_than,
            dry_run=dry_run,
        )

    def _resolve_table(self, table: str | LakeSoulTable) -> LakeSoulTable:
        if isinstance(table, LakeSoulTable):
            return table
        if isinstance(table, str):
            return self.table(table)
        raise TypeError(
            f"table must be a name or LakeSoulTable, got {type(table).__name__}"
        )

    def drop_vector_index(
        self,
        table: str | LakeSoulTable,
        column: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Drop a vector index through the table handle.

        Convenience wrapper around :meth:`LakeSoulTable.drop_vector_index`.
        """
        return self._resolve_table(table).drop_vector_index(column, **kwargs)

    def drop_table(
        self,
        name: str,
        namespace: str | None = None,
        *,
        if_exists: bool = False,
    ) -> None:
        """Drop a table.

        ``if_exists`` suppresses only :class:`TableNotFoundError`.

        Raises:
            TableNotFoundError: If the table does not exist and ``if_exists`` is false.
            MetadataError: If the metadata operation fails.
        """
        namespace = self._resolve_namespace(namespace)
        name = _case_fold_identifier(name)
        try:
            self._client.drop_table(name, namespace)
        except TableNotFoundError:
            if if_exists:
                return
            raise
        # Sample manifests live in a sibling table and go with the base table.
        try:
            self._client.drop_table(f"{name}{MANIFEST_TABLE_SUFFIX}", namespace)
        except TableNotFoundError:
            pass

    def _resolve_namespace(self, namespace: str | None) -> str:
        resolved = self._namespace if namespace is None else namespace
        if not resolved:
            raise ValueError("namespace must not be empty")
        return resolved

    def _merge_object_store_options(
        self,
        object_store_options: Mapping[str, str] | None,
    ) -> dict[str, str]:
        merged = dict(self._object_store_options)
        merged.update(
            _validate_string_mapping("object_store_options", object_store_options or {})
        )
        return merged

    def _commit_write_result(self, table: LakeSoulTable, result: WriteResult) -> None:
        files = [
            (
                file_info.partition,
                file_info.path,
                file_info.size,
                list(file_info.existing_columns),
            )
            for file_info in result.files
        ]
        if files:
            self._client.commit_data_files(table.name, table.namespace, files)
            maybe_vacuum_after_commit(self, table, {item[0] for item in files})


class LakeSoulTable:
    """A loaded LakeSoul table."""

    def __init__(self, catalog: LakeSoulCatalog, table_info: TableInfo) -> None:
        self._catalog = catalog
        self._table_info = table_info

    @property
    def catalog(self) -> LakeSoulCatalog:
        return self._catalog

    def _reset_query_session(self) -> None:
        """Drop the cached DataFusion session after index metadata changes.

        The session holds a metadata/catalog snapshot and vector snapshot
        caches.  Keeping it after a drop can let a query plan the old index;
        the next search creates a fresh session instead.
        """
        self._catalog._session = None

    @property
    def name(self) -> str:
        return self._table_info.table_name

    @property
    def namespace(self) -> str:
        return self._table_info.table_namespace

    @property
    def id(self) -> str:
        return self._table_info.table_id

    @property
    def path(self) -> str:
        return self._table_info.table_path

    @property
    def schema(self) -> pa.Schema:
        return _schema_from_metadata_str(self._table_info.table_schema, None)

    @property
    def properties(self) -> Mapping[str, Any]:
        return MappingProxyType(_parse_table_properties(self._table_info.properties))

    @property
    def partition_by(self) -> tuple[str, ...]:
        partition_by, _ = self._catalog._client.get_partition_and_pk_cols(
            self._table_info
        )
        return tuple(partition_by)

    @property
    def primary_keys(self) -> tuple[str, ...]:
        _, primary_keys = self._catalog._client.get_partition_and_pk_cols(
            self._table_info
        )
        return tuple(primary_keys)

    @property
    def hash_bucket_num(self) -> int:
        raw_value = self.properties.get("hashBucketNum", "1")
        try:
            value = int(raw_value)
        except (TypeError, ValueError) as error:
            raise ValueError(
                f"invalid hashBucketNum table property: {raw_value!r}"
            ) from error
        if value <= 0:
            raise ValueError(f"invalid hashBucketNum table property: {raw_value!r}")
        return value

    @property
    def blob_columns(self) -> tuple[str, ...]:
        """Columns externalized to side pack files via the ``blob_columns`` property."""
        raw = self._blob_columns_option()
        if raw is None:
            return ()
        parsed = json.loads(raw)
        return tuple(str(column) for column in parsed)

    def _blob_columns_option(self) -> str | None:
        raw = dict(self.properties).get("blob_columns")
        if raw is None:
            return None
        return raw if isinstance(raw, str) else json.dumps(raw)

    @property
    def vector_index_columns(self) -> tuple[str, ...]:
        """Columns declared in the ``vector_index_columns`` table property.

        Writers give these columns small row blocks so index builds and row
        lookups fetch less data per random access.
        """
        if "vector_index_columns" not in self.properties:
            return ()
        return tuple(str(config["column"]) for config in self._vector_configs())

    # -- vector search -------------------------------------------------------

    def _search_session(self, session: LakeSoulSession | None) -> LakeSoulSession:
        if session is not None:
            if not isinstance(session, LakeSoulSession):
                raise TypeError("session must be a LakesoulSession")
            return session
        return self.catalog.session()

    @staticmethod
    def _sql_identifier(name: str) -> str:
        return '"' + str(name).replace('"', '""') + '"'

    def _vector_search_sql(
        self,
        query: Sequence[float],
        *,
        column: str | None = None,
        top_k: int = 10,
        metric: str | None = None,
        filter: str | None = None,
        columns: Sequence[str] | None = None,
        with_distance: bool = False,
        table_ref: str | None = None,
    ) -> tuple[str, str, str]:
        """Build the vector-search SQL and return ``(sql, column, metric)``.

        The statement is exactly what a user would write by hand:

        ``SELECT <columns> FROM <table> [WHERE <filter>]
        ORDER BY <distance>(<column>, ARRAY[...]) <ASC|DESC> LIMIT <top_k>``

        so it runs through the regular pushdown rule and vector-index scan.
        """
        configs = self._vector_configs()
        if not configs:
            raise ValueError(
                "the table has no vector_index_columns property; create the "
                "table with vector_index=[...] to enable vector search"
            )
        if column is None:
            if len(configs) != 1:
                raise ValueError(
                    "the table declares several vector columns; pass 'column' "
                    f"explicitly (declared: {[c['column'] for c in configs]})"
                )
            column = str(configs[0]["column"])
        config = next((c for c in configs if c["column"] == column), None)
        if config is None:
            raise ValueError(
                f"column {column!r} is not declared in vector_index_columns"
            )
        if metric is not None and str(metric).upper() not in (
            "L2",
            "IP",
            "INNERPRODUCT",
        ):
            raise ValueError(f"metric must be 'L2' or 'IP', got {metric!r}")
        resolved_metric = metric if metric is not None else config.get("metric", "L2")
        resolved_metric = (
            "IP" if str(resolved_metric).upper() in ("IP", "INNERPRODUCT") else "L2"
        )
        _validate_int_option("top_k", top_k, minimum=1)
        if int(top_k) < 1:
            raise ValueError("top_k must be >= 1")
        values = [float(value) for value in query]
        if not values:
            raise ValueError("query must not be empty")
        if not all(math.isfinite(value) for value in values):
            raise ValueError("query vector must contain only finite numbers")
        expected_dim = config.get("dim")
        if expected_dim is not None and len(values) != int(expected_dim):
            raise ValueError(
                f"query dimension {len(values)} does not match the index "
                f"dimension {int(expected_dim)}"
            )
        if filter is not None and not isinstance(filter, str):
            raise TypeError(
                "filter must be a SQL predicate string, e.g. \"lang = 'zh'\""
            )

        literal = "ARRAY[" + ", ".join(f"{value:.9g}" for value in values) + "]"
        quoted_column = self._sql_identifier(column)
        distance = (
            f"array_distance({quoted_column}, {literal})"
            if resolved_metric == "L2"
            else f"inner_product({quoted_column}, {literal})"
        )
        order = "ASC" if resolved_metric == "L2" else "DESC"

        table_schema_names = [field.name for field in self.schema]
        if columns is None:
            selected = [name for name in table_schema_names if name != column]
        else:
            selected = [str(name) for name in columns]
            unknown = [name for name in selected if name not in table_schema_names]
            if unknown:
                raise ValueError(
                    f"unknown column(s) in columns: {unknown}; the table has "
                    f"{table_schema_names}"
                )
        select_list = ", ".join(self._sql_identifier(name) for name in selected)
        if with_distance:
            select_list += (
                f", {distance} AS {self._sql_identifier(VECTOR_DISTANCE_COLUMN)}"
            )
        where = f" WHERE ({filter})" if filter is not None else ""
        resolved_table_ref = (
            table_ref
            if table_ref is not None
            else (
                f'"lakesoul".{self._sql_identifier(self.namespace)}.'
                f"{self._sql_identifier(self.name)}"
            )
        )
        sql = (
            f"SELECT {select_list} FROM {resolved_table_ref}{where} "
            f"ORDER BY {distance} {order} LIMIT {int(top_k)}"
        )
        return sql, column, resolved_metric

    def to_sql(
        self,
        query: Sequence[float],
        *,
        column: str | None = None,
        top_k: int = 10,
        metric: str | None = None,
        filter: str | None = None,
        columns: Sequence[str] | None = None,
        with_distance: bool = False,
    ) -> str:
        """Return the SQL that :meth:`search` would execute.

        Useful for auditing a search and for running it through another
        DataFusion frontend.
        """
        sql, _, _ = self._vector_search_sql(
            query,
            column=column,
            top_k=top_k,
            metric=metric,
            filter=filter,
            columns=columns,
            with_distance=with_distance,
        )
        return sql

    def _native_id_only_search(
        self,
        query: Sequence[float],
        session: LakeSoulSession,
        *,
        column: str | None,
        top_k: int,
        metric: str | None,
        rerank: str,
        nprobe: int | None,
        exact_overfetch: int | None,
        columns: Sequence[str] | None,
        to: OutputFormat | None,
    ) -> Any | None:
        """Serve a primary-key-only single query from the native batch entry.

        The SQL search path and the native batch entry share the same index
        window, so for a projection of just ``id`` the native entry (with
        ``nq=1``) is the most direct route: it skips SQL planning and payload
        columns entirely.  Anything the native entry does not cover - filters,
        pinned snapshots/tags, distance output or payload columns - returns
        ``None`` so the caller keeps the SQL path.
        """
        if rerank not in ("index", "exact"):
            return None
        if not (
            self.primary_keys == ("id",)
            and "id" in self.schema.names
            and pa.types.is_int64(self.schema.field("id").type)
            and hasattr(session, "batch_search")
        ):
            return None
        sql, resolved_column, resolved_metric = self._vector_search_sql(
            query,
            column=column,
            top_k=top_k,
            metric=metric,
            columns=columns,
        )
        del sql
        table_names = [field.name for field in self.schema]
        if columns is None:
            selected = [name for name in table_names if name != resolved_column]
        else:
            selected = [str(name) for name in columns]
            unknown = [name for name in selected if name not in table_names]
            if unknown:
                raise ValueError(
                    f"unknown column(s) in columns: {unknown}; the table has "
                    f"{table_names}"
                )
        if selected != ["id"]:
            return None
        requested_nprobe = nprobe if nprobe is not None else session.nprobe
        _validate_int_option("nprobe", requested_nprobe, minimum=1)
        overfetch = 2 if exact_overfetch is None else int(exact_overfetch)
        if overfetch < 1:
            raise ValueError("exact_overfetch must be >= 1")
        try:
            result = session.batch_search(
                self.name,
                [list(query)],
                namespace=self.namespace,
                column=resolved_column,
                top_k=int(top_k),
                nprobe=int(requested_nprobe),
                parallelism=1,
                batch_size=0,
                exact=rerank == "exact",
                exact_overfetch=overfetch,
                metric=resolved_metric,
            )
        except Exception:  # noqa: BLE001 - keep the SQL path for any native miss
            return None
        ids = result.ids[0] if result.ids else []
        return convert(
            pa.table({"id": pa.array(ids, type=self.schema.field("id").type)}), to
        )

    def search(
        self,
        query: Sequence[float],
        *,
        column: str | None = None,
        top_k: int = 10,
        metric: str | None = None,
        rerank: str = "index",
        nprobe: int | None = None,
        exact_overfetch: int | None = None,
        filter: str | None = None,
        columns: Sequence[str] | None = None,
        with_distance: bool = False,
        session: LakeSoulSession | None = None,
        snapshot: int | None = None,
        tag: str | None = None,
        as_of: int | None = None,
        to: OutputFormat | None = None,
    ) -> Any:
        """Run a vector search and return the nearest rows as an Arrow table.

        The search is a lakehouse query: it runs on the session's DataFusion
        engine, so it follows the table's snapshot and merge-on-read semantics
        (latest version per primary key, CDC delete tombstones removed,
        range-partition pruning) and uses the vector-index fast paths when the
        index can serve it.  Results are ordered by distance: L2 ascending, IP
        descending.

        Args:
            query: Query vector (sequence of floats; dimension must match the
                index).
            column: Vector column to search.  Defaults to the only declared
                column; required when the table declares several.
            top_k: Number of rows to return.
            metric: ``"L2"`` or ``"IP"``.  Defaults to the index metric.  A
                metric that differs from the index falls back to a plain scan
                (same as the SQL path) instead of failing.
            rerank: ``"index"`` (default) orders by the index distance and
                does not read the vector column (approximate, faster);
                ``"exact"`` re-ranks candidates against the stored vectors.
            nprobe: IVFFlat clusters probed per bucket (session option; set to
                trade recall for latency).
            exact_overfetch: Candidates per bucket in exact mode
                (``top_k * this``).
            filter: SQL predicate (e.g. ``"lang = 'zh'"``) pushed down with
                the scan; partition columns prune files, other predicates are
                evaluated on the candidates (with iterative widening).
            columns: Projection; defaults to every non-vector column.  Extra
                columns stay on the fast path: only the kept rows are read.
            with_distance: Also return the distance in
                ``__lakesoul_vector_distance``.
            session: Session to query; defaults to the catalog's session.
            snapshot: Read a pinned snapshot (id from
                :meth:`LakeSoulCatalog.create_snapshot`) instead of the latest
                version.  Pinned reads skip the vector index (it describes the
                latest files) but keep the distance ordering exact.
            tag: Read the snapshot pinned by a tag.
            as_of: Read the latest versions committed at or before this Unix
                millisecond timestamp.

        Returns:
            A :class:`pyarrow.Table` ordered by distance.
        """
        selectors = [snapshot is not None, tag is not None, as_of is not None]
        if sum(selectors) > 1:
            raise ValueError("pass at most one of snapshot, tag or as_of")
        if rerank not in ("auto", "exact", "index"):
            raise ValueError(
                f"rerank must be 'auto', 'exact' or 'index', got {rerank!r}"
            )
        query_session = self._search_session(session)
        pinned = snapshot is not None or tag is not None or as_of is not None
        if not pinned and filter is None and not with_distance:
            native = self._native_id_only_search(
                query,
                query_session,
                column=column,
                top_k=top_k,
                metric=metric,
                rerank=rerank,
                nprobe=nprobe,
                exact_overfetch=exact_overfetch,
                columns=columns,
                to=to,
            )
            if native is not None:
                return native
        alias: str | None = None
        if pinned:
            alias = query_session.register_snapshot(
                self.name,
                namespace=self.namespace,
                snapshot=snapshot,
                tag=tag,
                as_of=as_of,
            )
        try:
            sql, _, _ = self._vector_search_sql(
                query,
                column=column,
                top_k=top_k,
                metric=metric,
                filter=filter,
                columns=columns,
                with_distance=with_distance,
                table_ref=alias,
            )
            options: dict[str, object] = {}
            if rerank != "auto":
                options["rerank"] = rerank
            _validate_int_option("nprobe", nprobe, minimum=1)
            _validate_int_option("exact_overfetch", exact_overfetch, minimum=1)
            if nprobe is not None:
                options["nprobe"] = int(nprobe)
            if exact_overfetch is not None:
                options["exact_overfetch"] = int(exact_overfetch)
            if options:
                query_session.set_vector_search(**options)
            return convert(query_session.sql(sql), to)
        finally:
            if alias is not None:
                query_session.unregister(alias)

    def warmup_vector_index(
        self,
        *,
        column: str | None = None,
        query: Sequence[float] | None = None,
        nprobe: int = 16,
        session: LakeSoulSession | None = None,
    ) -> dict[str, Any]:
        """Warm this table's vector index into the session caches.

        Runs one real search with a small ``nprobe`` (default 16) and discards
        the rows: it resolves the snapshot, loads the selector/shard index and
        fills the lazy cluster/snapshot caches, so the first user query does not
        pay the cold-load cost. The warmup uses the same engine and parameters
        as :meth:`search`; it never changes the index or any query semantics.

        Args:
            column: Vector column; defaults to the first declared index column.
            query: Optional query vector; defaults to zeros with the index dim.
            nprobe: Clusters probed during warmup (small on purpose).
            session: Session to warm; defaults to the catalog's session.

        Returns:
            ``{"status": "ok", "column": ..., "dim": ..., "latency_ms": ...}``.
        """
        configs: list[dict[str, Any]] = []
        raw_configs = self.properties.get("vector_index_columns")
        if raw_configs:
            try:
                parsed = (
                    json.loads(raw_configs)
                    if isinstance(raw_configs, str)
                    else raw_configs
                )
                if isinstance(parsed, dict):
                    parsed = [parsed]
                if isinstance(parsed, list):
                    configs = [item for item in parsed if isinstance(item, dict)]
            except (TypeError, ValueError):
                configs = []
        if column is None:
            if not configs:
                raise ValueError(
                    "table has no vector index column; pass column explicitly"
                )
            column = str(configs[0].get("column"))
        dim: int | None = None
        for config in configs:
            if str(config.get("column")) == column:
                try:
                    dim = int(config["dim"])
                except (KeyError, TypeError, ValueError):
                    dim = None
        if dim is None:
            field = self.schema.field(column)
            field_type = field.type
            if pa.types.is_fixed_size_list(field_type):
                dim = field_type.list_size
            elif pa.types.is_list(field_type) or pa.types.is_large_list(field_type):
                raise ValueError(
                    f"cannot infer the dimension of vector column {column!r}; "
                    "pass query explicitly"
                )
            else:
                raise ValueError(f"column {column!r} is not a fixed-size vector column")
        warmup_query = (
            [float(value) for value in query] if query is not None else [0.0] * int(dim)
        )
        started = time.perf_counter()
        self.search(
            warmup_query,
            column=column,
            top_k=1,
            rerank="index",
            nprobe=nprobe,
            session=session,
        )
        return {
            "status": "ok",
            "column": column,
            "dim": int(dim),
            "latency_ms": round((time.perf_counter() - started) * 1000.0, 1),
        }

    @staticmethod
    def _identifier_pattern(name: str) -> str:
        escaped = re.escape(str(name))
        return f'(?:"{escaped}"|{escaped})'

    def _rewrite_table_reference(self, sql: str, alias: str) -> str:
        """Point this table's references in ``sql`` at a pinned view.

        Both forms are accepted: the fully-qualified quoted name produced by
        :meth:`to_sql` and a plain ``lakesoul.<namespace>.<table>`` spelling.
        """
        pattern = re.compile(
            self._identifier_pattern("lakesoul")
            + r"\s*\.\s*"
            + self._identifier_pattern(self.namespace)
            + r"\s*\.\s*"
            + self._identifier_pattern(self.name),
            re.IGNORECASE,
        )
        return pattern.sub(lambda _match: alias, sql)

    def sql(
        self,
        sql: str,
        *,
        session: LakeSoulSession | None = None,
        snapshot: int | None = None,
        tag: str | None = None,
        as_of: int | None = None,
        to: OutputFormat | None = None,
    ) -> Any:
        """Run an arbitrary lakehouse SQL query against this table's catalog.

        Vector search is one shape of such a query::

            table.sql(
                'SELECT id FROM "lakesoul".default.docs '
                "ORDER BY array_distance(embedding, ARRAY[0.1, 0.2]) LIMIT 10"
            )

        The statement may join other LakeSoul tables, aggregate, filter and
        project freely; it runs on the same engine as :meth:`search`.  Pass
        ``snapshot``/``tag``/``as_of`` to run the statement against a pinned
        version of this table: every occurrence of this table's name is
        rewritten to a time-travel view for the duration of the query.
        """
        query_session = self._search_session(session)
        if snapshot is not None or tag is not None or as_of is not None:
            alias = query_session.register_snapshot(
                self.name,
                namespace=self.namespace,
                snapshot=snapshot,
                tag=tag,
                as_of=as_of,
            )
            try:
                return query_session.sql(
                    self._rewrite_table_reference(sql, alias), to=to
                )
            finally:
                query_session.unregister(alias)
        return query_session.sql(sql, to=to)

    def search_batch(
        self,
        queries: Sequence[Sequence[float]],
        *,
        column: str | None = None,
        top_k: int = 10,
        metric: str | None = None,
        rerank: str = "index",
        nprobe: int | None = None,
        exact_overfetch: int | None = None,
        batch_size: int = 1024,
        parallelism: int = 1,
        session: LakeSoulSession | None = None,
    ) -> BatchSearchResult:
        """Run a batch of vector queries and return one primary-key list each.

        Prefers the native snapshot batch entry (one shard resolution and one
        ranking pass for the whole call, same semantics as the SQL path).  When
        the table cannot use it - the native entry requires a single Int64
        primary key named ``id``; exact mode also needs a proven snapshot
        coverage, `LAKESOUL_CACHE` decoded-block cache and per-file index ranks
        (several data files per hash bucket are supported) - the batch falls back to
        one SQL search per query.  The fallback gives identical ids, just
        slower (it re-plans the search per query).

        Args:
            queries: Query vectors (``(nq, dim)``); all must have the same
                dimension.
            column: Vector column; defaults to the only declared column.
            top_k: Neighbours returned per query.
            metric: ``"L2"`` or ``"IP"``; defaults to the index metric.
            rerank: ``"index"`` (default; index ordering, no vector-column
                reads) or ``"exact"`` (re-rank by stored vectors).
            nprobe: Clusters probed per bucket; defaults to the session's
                ``nprobe``.
            exact_overfetch: Candidates per bucket in exact mode
                (``top_k * this``); defaults to the native entry's 10.
            batch_size: Queries per snapshot batch (``0`` = the API default).
            parallelism: Cluster-probe parallelism inside one shard.
            session: Session to query; defaults to the catalog's session.

        Returns:
            :class:`lakesoul.session.BatchSearchResult`; use
            ``result.ids`` or ``result.to_arrow()``.
        """
        if rerank not in ("auto", "exact", "index"):
            raise ValueError(
                f"rerank must be 'auto', 'exact' or 'index', got {rerank!r}"
            )
        if queries is None or len(queries) == 0:
            return BatchSearchResult(ids=[])
        values = [[float(value) for value in query] for query in queries]
        _validate_int_option("top_k", top_k, minimum=1)
        _validate_int_option("nprobe", nprobe, minimum=1)
        _validate_int_option("exact_overfetch", exact_overfetch, minimum=1)
        _validate_int_option("parallelism", parallelism, minimum=1)
        if any(not math.isfinite(value) for query in values for value in query):
            raise ValueError("query vectors must contain only finite numbers")
        dimensions = {len(query) for query in values}
        if len(dimensions) > 1:
            raise ValueError(
                f"all queries must have the same dimension, got {sorted(dimensions)}"
            )
        if not values[0]:
            raise ValueError("query must not be empty")
        query_session = self._search_session(session)
        # Validate column/metric/dimension and reuse the resolved values.
        _, resolved_column, resolved_metric = self._vector_search_sql(
            values[0], column=column, top_k=10, metric=metric
        )
        config = next(
            (c for c in self._vector_configs() if c["column"] == resolved_column),
            None,
        )
        expected_dim = config.get("dim") if config is not None else None
        if expected_dim is not None:
            for index, query in enumerate(values):
                if len(query) != int(expected_dim):
                    raise ValueError(
                        f"query {index} dimension {len(query)} does not match "
                        f"the index dimension {int(expected_dim)}"
                    )
        requested_nprobe = nprobe if nprobe is not None else query_session.nprobe
        exact = rerank == "exact"
        overfetch = 2 if exact_overfetch is None else int(exact_overfetch)
        if overfetch < 1:
            raise ValueError("exact_overfetch must be >= 1")
        if batch_size < 0:
            raise ValueError("batch_size must be >= 0")

        native_supported = (
            self.primary_keys == ("id",)
            and "id" in self.schema.names
            and pa.types.is_int64(self.schema.field("id").type)
        )
        if native_supported:
            try:
                return query_session.batch_search(
                    self.name,
                    values,
                    namespace=self.namespace,
                    column=resolved_column,
                    top_k=top_k,
                    nprobe=int(requested_nprobe),
                    parallelism=int(parallelism),
                    batch_size=int(batch_size),
                    exact=exact,
                    exact_overfetch=overfetch,
                    metric=resolved_metric,
                )
            except LakeSoulQueryError as error:
                # The native snapshot batch cannot serve this table; keep the
                # result identical with the per-query SQL fallback.
                fallback_error = error
        else:
            fallback_error = None
        try:
            return self._search_batch_via_sql(
                values,
                column=resolved_column,
                metric=resolved_metric,
                top_k=top_k,
                rerank=rerank,
                nprobe=requested_nprobe,
                exact_overfetch=exact_overfetch,
                session=query_session,
            )
        except Exception as error:  # noqa: BLE001 - surface both failures
            if fallback_error is not None:
                raise LakeSoulQueryError(
                    f"native batch search failed ({fallback_error}); the SQL "
                    f"fallback failed too: {error}"
                ) from error
            raise

    def _search_batch_via_sql(
        self,
        queries: list[list[float]],
        *,
        column: str,
        metric: str,
        top_k: int,
        rerank: str,
        nprobe: int | None,
        exact_overfetch: int | None,
        session: LakeSoulSession,
    ) -> BatchSearchResult:
        """Per-query SQL fallback used when the native batch cannot run."""
        primary_key = self.primary_keys[0] if self.primary_keys else "id"
        effective_rerank = "index" if rerank == "auto" else rerank
        # Apply the search options once for the whole batch: `table.search`
        # issues a `SET` per call when options are passed, and doing that per
        # query would roughly double the fallback cost.  A per-query search
        # that passes no options then reuses the session settings.
        batch_options: dict[str, object] = {"rerank": effective_rerank}
        if nprobe is not None:
            batch_options["nprobe"] = int(nprobe)
        if exact_overfetch is not None:
            batch_options["exact_overfetch"] = int(exact_overfetch)
        session.set_vector_search(**batch_options)
        ids: list[list[int]] = []
        for query in queries:
            # Keys only: asking for the distance column would force the
            # engine to evaluate the distance expression above the scan, which
            # disables the candidate/block fast paths and can re-read the
            # whole vector column per query.
            rows = self.search(
                query,
                column=column,
                top_k=top_k,
                metric=metric,
                rerank=effective_rerank,
                columns=[primary_key],
                with_distance=False,
                session=session,
            )
            ids.append([int(value) for value in rows.column(primary_key).to_pylist()])
        return BatchSearchResult(ids=ids, distances=None)

    def distributed(
        self,
        *,
        engine: str = "threads",
        num_workers: int = 4,
        session: LakeSoulSession | None = None,
    ) -> Any:
        """Return a distributed search driver for this table.

        Range partitions are searched in parallel by several workers and their
        local top-k is merged on the driver.  ``engine="threads"`` needs no
        extra dependency; ``"ray"``/``"dask"`` run each worker in the
        respective framework.  Tables without range partitions fall back to a
        single-node search (the fan-out unit is a partition).

        Example:
            >>> dist = table.distributed(engine="threads", num_workers=8)
            >>> rows = dist.search(query, top_k=10, filter="lang = 'zh'")
        """
        from .distributed import DistributedSearch

        return DistributedSearch(
            self, engine=engine, num_workers=num_workers, session=session
        )

    def _native_batch_supported(self) -> bool:
        """True when the native snapshot batch entry can serve this table."""
        return (
            self.primary_keys == ("id",)
            and "id" in self.schema.names
            and pa.types.is_int64(self.schema.field("id").type)
        )

    def scan(
        self,
        *,
        partitions: Mapping[str, str] | None = None,
        columns: Sequence[str] | str | None = None,
        filter: ds.Expression | None = None,
        batch_size: int = DEFAULT_SCAN_BATCH_SIZE,
        thread_count: int = 1,
        rank: int | None = None,
        world_size: int | None = None,
        retain_partition_columns: bool = True,
        object_store_options: Mapping[str, str] | None = None,
    ) -> LakeSoulScan:
        """
        when `filter` is not None and references the range column,
        retain_partition_columns` must be True.
        """
        return LakeSoulScan(
            table=self,
            partitions=_normalize_string_mapping("partitions", partitions or {}),
            columns=_normalize_optional_columns(columns),
            filter=_validate_filter(filter),
            batch_size=batch_size,
            thread_count=thread_count,
            rank=rank,
            world_size=world_size,
            retain_partition_columns=retain_partition_columns,
            object_store_options=self._catalog._merge_object_store_options(
                object_store_options
            ),
        )

    def scan_plan(
        self,
        partitions: Mapping[str, str] | None = None,
    ) -> tuple[Any, ...]:
        return tuple(
            self._catalog._client.get_scan_plan_partitions(
                self.name,
                partitions=dict(partitions or {}),
                namespace=self.namespace,
            )
        )

    def write_config(
        self,
        *,
        format: PhysicalFormat = "vortex-compact",
    ) -> TableWriteConfig:
        if format not in {"parquet", "vortex", "vortex-compact"}:
            raise ValueError("format must be 'parquet', 'vortex', or 'vortex-compact'")
        return TableWriteConfig(
            table_name=self.name,
            namespace=self.namespace,
            path=self.path,
            schema=self.schema,
            primary_keys=self.primary_keys,
            partition_by=self.partition_by,
            hash_bucket_num=self.hash_bucket_num,
            format=format,
            vector_columns=self.vector_index_columns,
            blob_columns=self._blob_columns_option(),
        )

    def _vector_layout_write_options(
        self, options: Mapping[str, str] | None
    ) -> dict[str, str]:
        """Map table-level vector layout properties to writer options."""
        return _vector_layout_write_options(self.properties, options)

    def write_arrow(
        self,
        data: pa.RecordBatch | pa.Table | pa.RecordBatchReader,
        *,
        format: PhysicalFormat = "vortex-compact",
        batch_size: int = 8192,
        thread_num: int | None = 1,
        max_file_size: int | None = None,
        max_row_group_size: int = 250_000,
        object_store_options: Mapping[str, str] | None = None,
        options: Mapping[str, str] | None = None,
        auto_build_vector_index: bool = True,
        auto_build_index: bool | None = None,
    ) -> WriteResult:
        """Write Arrow data and publish its files.

        Vector index maintenance is deferred: this call only commits data, and
        the maintenance worker (or an explicit ``build_vector_index``) publishes
        the index later.  Configured text indexes are still updated here.

        ``auto_build_vector_index``/``auto_build_index`` are kept for source
        compatibility and now only gate text-index auto maintenance; vector
        writes never build an index in the write path.
        """
        # ``auto_build_index`` is the generic spelling; the vector-named
        # parameter is kept working for existing callers.
        auto_build = (
            auto_build_vector_index
            if auto_build_index is None
            else bool(auto_build_index)
        )
        # Fail before writing/committing if an auto-build cannot be satisfied.
        if auto_build:
            self._require_index_writable()
        write_config = self.write_config(format=format)
        if not isinstance(data, (pa.RecordBatch, pa.Table, pa.RecordBatchReader)):
            raise TypeError(
                "data must be a pyarrow.RecordBatch, Table, or RecordBatchReader"
            )
        contribution_schema = validate_write_schema(
            data.schema,
            write_config.schema,
            primary_keys=write_config.primary_keys,
            partition_by=write_config.partition_by,
        )
        data = normalize_write_data(
            data, contribution_schema, constraints=write_config.schema
        )
        writer_config = IOConfig(
            path=write_config.path,
            schema=contribution_schema,
            format=write_config.format,
            primary_keys=write_config.primary_keys,
            partition_by=write_config.partition_by,
            vector_columns=tuple(
                column
                for column in write_config.vector_columns
                if column in contribution_schema.names
            ),
            hash_bucket_num=write_config.hash_bucket_num,
            batch_size=batch_size,
            thread_num=thread_num,
            max_file_size=max_file_size,
            max_row_group_size=max_row_group_size,
            object_store_options=self._catalog._merge_object_store_options(
                object_store_options
            ),
            options=merge_blob_option(
                self._vector_layout_write_options(options),
                write_config.blob_columns,
            ),
        )
        with Writer(writer_config) as writer:
            writer.write(data)
        result = writer.result
        if result is None:
            raise RuntimeError("writer finished without a result")
        self._catalog._commit_write_result(self, result)

        if auto_build:
            self._auto_build_after_write(result)

        return result

    def _auto_build_after_write(self, result: WriteResult) -> None:
        """Update configured text indexes for an already committed write."""
        file_infos = list(result.files)
        if not file_infos or not _index.table_index_configs(self, "text"):
            return
        self._auto_build_index_kind("text", file_infos)

    def _auto_build_index_kind(self, kind: str, file_infos: list[FileInfo]) -> None:
        """Incrementally maintain a configured text index after a data commit.

        Vector index maintenance is deferred-only; no path in this helper may
        publish vector ledger entries, even if called directly with that kind.
        """
        if kind != "text" or _index.find_index_kind_spec(kind) is None:
            return
        cdc_column = _index.text_cdc_column_from_properties(
            getattr(self, "properties", {}) or {}
        )
        for config in _index.table_index_configs(self, kind):
            column = config["column"]
            # A sparse CDC write may omit the text column while still
            # updating/deleting rows (or changing active file coverage).
            # Rebuild the touched partitions from all active files regardless
            # of which columns this batch carried; the CDC-aware reader
            # resolves current visible text. Non-CDC sparse writes keep the
            # existing "only index files carrying the column" behavior.
            if cdc_column:
                _index.incremental_build_index(
                    kind, table=self, file_infos=file_infos, column=column
                )
                continue
            # Sparse writes contribute only columns present in their files.
            column_files = [
                file_info
                for file_info in file_infos
                if column in file_info.existing_columns
            ]
            if column_files:
                _index.incremental_build_index(
                    kind, table=self, file_infos=column_files, column=column
                )

    def write_ray(
        self,
        dataset: Any,
        *,
        format: PhysicalFormat = "vortex-compact",
        batch_size: int = 8192,
        thread_num: int | None = 1,
        max_file_size: int | None = None,
        max_row_group_size: int = 250_000,
        object_store_options: Mapping[str, str] | None = None,
        options: Mapping[str, str] | None = None,
        ray_remote_args: Mapping[str, Any] | None = None,
        concurrency: int | None = None,
    ) -> None:
        from lakesoul.ray.write_lakesoul import write_lakesoul

        write_lakesoul(
            dataset,
            self,
            format=format,
            batch_size=batch_size,
            thread_num=thread_num,
            max_file_size=max_file_size,
            max_row_group_size=max_row_group_size,
            object_store_options=object_store_options,
            options=_vector_layout_write_options(
                getattr(self, "properties", {}), options
            ),
            ray_remote_args=ray_remote_args,
            concurrency=concurrency,
        )

    def write_daft(
        self,
        dataframe: Any,
        *,
        format: PhysicalFormat = "vortex-compact",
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
        """Write a Daft DataFrame (distributed).

        If the table declares text index properties, they are updated after
        the write commits via a distributed ``@daft.cls`` actor-pool UDF over
        the new files.  Vector maintenance is deferred-only: the daft write
        never builds the vector index, which the maintenance worker publishes
        later.  Pass ``auto_build_vector_index=False`` to skip the text
        actor-pool update.
        """
        from lakesoul.daft import write_lakesoul

        return write_lakesoul(
            dataframe,
            self,
            format=format,
            batch_size=batch_size,
            thread_num=thread_num,
            max_file_size=max_file_size,
            max_row_group_size=max_row_group_size,
            object_store_options=object_store_options,
            options=_vector_layout_write_options(
                getattr(self, "properties", {}), options
            ),
            results_buffer_size=results_buffer_size,
            auto_build_vector_index=auto_build_vector_index,
            vector_index_cpus=vector_index_cpus,
        )

    def build_vector_index(
        self,
        *,
        column: str | None = None,
        dim: int | None = None,
        nlist: int | None = None,
        total_bits: int | None = None,
        metric: str | None = None,
        rotator_type: str | None = None,
        seed: int | None = None,
        use_faster_config: bool | None = None,
        sample_per_centroid: int | None = None,
        partition_desc: str | None = None,
        partitions: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Build or update the IVF+RaBitQ vector index for this table.

        The vector column and all index params are auto-detected from the
        ``vector_index_columns`` table property; explicit args override them.

        Args:
            column: Vector column name (auto-detected if omitted).
            dim: Vector dimension (auto-detected if omitted).
            nlist: Number of IVF clusters.
            total_bits: RaBitQ total bits.
            metric: Distance metric, ``"L2"`` or ``"IP"``.
            rotator_type: Rotation type, ``"FhtKac"`` or ``"Matrix"``.
            seed: Random seed.
            use_faster_config: Enable fast quantization.
            sample_per_centroid: k-means training vectors per IVF centroid
                (default 64). The reservoir keeps at most
                ``nlist * sample_per_centroid`` vectors; every shard row is
                still quantized and indexed.
            partition_desc: Build index for a single partition, e.g.
                ``"range=2024-01-01"``.  When omitted, builds for all
                partitions.
            partitions: Shorthand for partition_desc — a mapping of
                partition column names to values.  Only one of
                *partition_desc* or *partitions* may be specified.

        Returns:
            Dict with summary: ``{"status": "ok", "partitions": 2, ...}``.
        """
        if partition_desc is not None and partitions is not None:
            raise ValueError("partition_desc and partitions are mutually exclusive")

        # Auto-detect column + params from table properties; explicit args win.
        config = _index.config_for_column(
            self._index_configs("vector"),
            column,
            overrides={
                "dim": dim,
                "nlist": nlist,
                "total_bits": total_bits,
                "metric": metric,
                "rotator_type": rotator_type,
                "seed": seed,
                "use_faster_config": use_faster_config,
                "sample_per_centroid": sample_per_centroid,
            },
        )
        self._require_vector_dim(config)
        store_config = _index.default_object_store_config(
            catalog=self._catalog, table=self
        )

        if partition_desc is not None:
            return _index.rename_summary_key(
                _index.build_partition_index(
                    "vector",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=partition_desc,
                    config=config,
                    store_config=store_config,
                ),
                "vector_column",
            )

        if partitions is not None:
            return _index.rename_summary_key(
                _index.build_partition_index(
                    "vector",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=self._partition_desc(partitions),
                    config=config,
                    store_config=store_config,
                ),
                "vector_column",
            )

        # Build for all partitions
        return _index.rename_summary_key(
            _index.build_table_index(
                "vector",
                table_name=self.name,
                namespace=self.namespace,
                configs=[config],
                store_config=store_config,
            ),
            "vector_column",
        )

    def drop_vector_index(
        self,
        column: str | None = None,
        *,
        partition_desc: str | None = None,
        partitions: Mapping[str, str] | None = None,
        keep_declaration: bool | None = None,
        purge_files: bool = True,
        dry_run: bool = False,
        if_exists: bool = True,
        grace_seconds: float = 0.0,
        wait_for_cleanup: bool = True,
    ) -> dict[str, Any]:
        """Drop the IVF+RaBitQ vector index for this table.

        By default the column declaration is removed from
        ``vector_index_columns`` so later writes do not rebuild the index.
        Dropping a single partition keeps the declaration and requires
        ``keep_declaration=True``.

        Args:
            column: Column to drop; ``None`` means all declared vector columns.
            partition_desc: Drop only one partition's shards.
            partitions: Partition-column mapping shorthand.
            keep_declaration: Keep ``vector_index_columns`` unchanged.
                Defaults to ``True`` for a partition-scoped drop, otherwise
                ``False``.
            purge_files: Delete the ``_vector_index/...`` objects as well.
            dry_run: Only report what would be deleted.
            if_exists: Do not fail when the index is absent.
            grace_seconds: Keep index objects for this many seconds after the
                control plane is removed, so readers holding an old commit can
                finish.  ``0`` deletes immediately.
            wait_for_cleanup: When false, return after removing the control
                plane; a background drop job finishes object cleanup and
                ``drop_id`` identifies it.

        Returns:
            Dict with ``shards_dropped``, ``objects_deleted``,
            ``bytes_deleted``, ``declaration_removed``, ``dry_run`` and the
            resolved columns/partitions.
        """
        if partition_desc is not None and partitions is not None:
            raise ValueError("partition_desc and partitions are mutually exclusive")
        if partitions is not None:
            partition_desc = self._partition_desc(partitions)

        if keep_declaration is None:
            keep_declaration = partition_desc is not None
        elif partition_desc is not None and not keep_declaration:
            raise ValueError(
                "partition-scoped drop requires keep_declaration=True: "
                "other partitions still use the vector_index_columns entry"
            )

        from .vector_index import drop_vector_index as _drop_vector_index

        result = _drop_vector_index(
            self.name,
            self.namespace,
            vector_column=column,
            partition_desc=partition_desc,
            keep_declaration=keep_declaration,
            purge_files=purge_files,
            dry_run=dry_run,
            if_exists=if_exists,
            grace_seconds=grace_seconds,
            wait_for_cleanup=wait_for_cleanup,
            store_config=_index.default_object_store_config(
                catalog=self._catalog, table=self
            ),
        )
        # The table object holds a snapshot of table_info.  Refresh it so a
        # later write on this object does not resurrect the dropped
        # vector_index_columns declaration.
        if not dry_run:
            self._table_info = self._catalog.table(
                self.name, namespace=self.namespace
            )._table_info
            self._reset_query_session()
        return result

    def declare_vector_index(self, configs: Sequence[Mapping[str, Any]]) -> None:
        """Re-add or replace ``vector_index_columns`` declarations.

        This clears the drop tombstone for the declared columns, so a
        ``drop_vector_index(keep_declaration=False)`` can be followed by
        ``rebuild_vector_index()``.
        """
        from .vector_index import declare_vector_index as _declare

        folded = []
        for config in configs:
            config = dict(config)
            config["column"] = _case_fold_identifier(config["column"])
            folded.append(config)
        _validate_vector_index_configs(folded, self.schema, self.primary_keys)
        _declare(self.name, self.namespace, folded)
        self._table_info = self._catalog.table(
            self.name, namespace=self.namespace
        )._table_info
        self._reset_query_session()

    def recreate_vector_index(
        self,
        *,
        column: str,
        dim: int,
        nlist: int | None = None,
        total_bits: int | None = None,
        metric: str | None = None,
        rotator_type: str | None = None,
        seed: int | None = None,
        use_faster_config: bool | None = None,
        sample_per_centroid: int | None = None,
        partition_desc: str | None = None,
        partitions: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Re-declare and rebuild a dropped vector index.

        Parameters left as ``None`` keep the current declaration's value (for
        example an ``IP`` index stays ``IP`` instead of silently becoming
        ``L2``).  When no declaration exists (the drop removed it), the usual
        defaults apply.
        """
        folded_column = _case_fold_identifier(column)
        existing = self._vector_config_for(folded_column) or {}

        def keep(value: Any, key: str, default: Any) -> Any:
            return value if value is not None else existing.get(key, default)

        config = {
            "column": folded_column,
            "dim": dim,
            "nlist": int(keep(nlist, "nlist", 1024)),
            "total_bits": int(keep(total_bits, "total_bits", 7)),
            "metric": keep(metric, "metric", "L2"),
            "rotator_type": keep(rotator_type, "rotator_type", "FhtKac"),
            "seed": int(keep(seed, "seed", 42)),
            "use_faster_config": bool(
                keep(use_faster_config, "use_faster_config", True)
            ),
            "sample_per_centroid": int(
                keep(sample_per_centroid, "sample_per_centroid", 64)
            ),
        }
        if "rebuild_mode" in existing:
            config["rebuild_mode"] = existing["rebuild_mode"]
        if "max_delta_ratio" in existing:
            config["max_delta_ratio"] = existing["max_delta_ratio"]
        self.declare_vector_index([config])
        return self.rebuild_vector_index(
            column=column,
            partition_desc=partition_desc,
            partitions=partitions,
        )

    def gc_dropped_vector_index_objects(self) -> dict[str, Any]:
        """Sweep objects left behind by a failed/deferred vector-index drop.

        Tombstones are retained to block stale writers; an explicit
        ``rebuild_vector_index()`` claims and clears them.
        """
        from .vector_index import gc_dropped_vector_index_objects as _gc

        return _gc(
            self.name,
            self.namespace,
            store_config=_index.default_object_store_config(
                catalog=self._catalog, table=self
            ),
        )

    def gc_vector_index_objects(
        self,
        *,
        column: str | None = None,
        partitions: Sequence[str] | Mapping[str, str] | None = None,
        grace_seconds: float = 300.0,
        keep_generations: int = 1,
    ) -> dict[str, Any]:
        """Disabled compatibility entry point for the legacy direct vector GC.

        The unified ``lakesoul index_maintenance`` worker reclaims retired
        objects automatically through the registry; use
        ``gc_dropped_vector_index_objects()`` for a drop retry. Calling this
        method raises an explicit error from the native layer.
        """
        from .vector_index import gc_vector_index_objects as _gc

        if partitions is not None and not isinstance(partitions, (list, tuple, set)):
            partitions = [self._partition_desc(partitions)]
        elif partitions is not None:
            partitions = list(partitions)
        configs = _index.table_index_configs(self, "vector")
        columns = (
            [column] if column is not None else [entry["column"] for entry in configs]
        )
        if not columns:
            raise ValueError(
                f"Table '{self.name}' declares no vector index column to sweep."
            )
        store_config = _index.default_object_store_config(
            catalog=self._catalog, table=self
        )
        results = [
            _gc(
                self.name,
                self.namespace,
                column=vector_column,
                partitions=partitions,
                grace_seconds=grace_seconds,
                keep_generations=keep_generations,
                store_config=store_config,
            )
            for vector_column in columns
        ]
        if len(results) == 1:
            return results[0]
        totals: dict[str, Any] = {
            "status": "ok",
            "table_name": self.name,
            "namespace": self.namespace,
            "columns": columns,
            "shards_scanned": 0,
            "commits_deleted": 0,
            "objects_deleted": 0,
            "bytes_deleted": 0,
            "orphan_shards_deleted": 0,
            "details": [],
        }
        for report in results:
            for key in (
                "shards_scanned",
                "commits_deleted",
                "objects_deleted",
                "bytes_deleted",
                "orphan_shards_deleted",
            ):
                totals[key] += int(report.get(key, 0) or 0)
            totals["details"].extend(report.get("details", []))
        return totals

    def rebuild_vector_index(
        self,
        *,
        column: str | None = None,
        partition_desc: str | None = None,
        partitions: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Rebuild the IVF+RaBitQ vector index from scratch for this table.

        Unlike incremental writes — which append vectors to the centroids
        trained at the original build — a rebuild re-reads every active data
        file of each shard, re-trains the IVF centroids on the full dataset,
        and publishes a new index generation.  Use this after the data
        distribution has drifted (or call it proactively as maintenance).

        A full-table rebuild (``partition_desc`` and ``partitions`` both
        omitted) uses the proof-publishing maintenance path.  A
        partition-scoped rebuild uses the proof-publishing per-shard builder
        for that partition, so it also publishes an ``index_source_snapshot``
        and is immediately usable by proof-gated index-only queries.

        Args:
            column: Vector column to rebuild.  When omitted, rebuilds all
                configured ``vector_index_columns``.
            partition_desc: Rebuild a single partition, e.g.
                ``"range=2024-01-01"``.  When omitted, rebuilds all
                partitions.
            partitions: Shorthand for partition_desc — a mapping of
                partition column names to values.

        Returns:
            Dict with summary: ``{"status": "ok", "partitions": N, ...}``.
        """
        if partition_desc is not None and partitions is not None:
            raise ValueError("partition_desc and partitions are mutually exclusive")

        configs = self._index_configs("vector")
        if not configs:
            raise ValueError(
                "table has no vector_index_columns configured; nothing to rebuild"
            )
        columns = [column] if column is not None else [c["column"] for c in configs]
        unknown = [c for c in columns if self._vector_config_for(c) is None]
        if unknown:
            raise ValueError(
                f"column(s) {unknown} are not configured for vector indexing"
            )
        selected = (
            [c for c in configs if c["column"] == column]
            if column is not None
            else configs
        )

        store_config = _index.default_object_store_config(
            catalog=self._catalog, table=self
        )

        results = []
        for config in selected:
            if partition_desc is not None:
                result = _index.build_partition_index(
                    "vector",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=partition_desc,
                    config=config,
                    store_config=store_config,
                    rebuild=True,
                )
            elif partitions is not None:
                result = _index.build_partition_index(
                    "vector",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=self._partition_desc(partitions),
                    config=config,
                    store_config=store_config,
                    rebuild=True,
                )
            else:
                result = _index.build_table_index(
                    "vector",
                    table_name=self.name,
                    namespace=self.namespace,
                    configs=[config],
                    store_config=store_config,
                    rebuild=True,
                )
            results.append(_index.rename_summary_key(result, "vector_column"))

        return {
            "status": "ok",
            "table_name": self.name,
            "columns": columns,
            "results": results,
        }

    def build_text_index(
        self,
        *,
        column: str | None = None,
        tokenizer: str | None = None,
        with_positions: bool | None = None,
        stored: bool | None = None,
        partition_desc: str | None = None,
        partitions: Mapping[str, str] | None = None,
        rebuild: bool = False,
    ) -> dict[str, Any]:
        """Build or update the Tantivy text index for this table.

        The text column and its tokenizer options are auto-detected from the
        ``text_index_columns`` table property; explicit args override them.

        Args:
            column: Text column name (auto-detected if omitted).
            tokenizer: Tokenizer name (auto-detected if omitted).
            with_positions: Index term positions.
            stored: Store the original text in the index.
            partition_desc: Build index for a single partition, e.g.
                ``"range=2024-01-01"``.
            partitions: Shorthand for partition_desc — a mapping of
                partition column names to values.
            rebuild: When true, rebuild every shard from all of its active
                data files instead of appending a delta split.

        Returns:
            Dict with summary: ``{"status": "ok", "partitions": 2, ...}``.
        """
        if partition_desc is not None and partitions is not None:
            raise ValueError("partition_desc and partitions are mutually exclusive")

        config = _index.config_for_column(
            self._index_configs("text"),
            column,
            overrides={
                "tokenizer": tokenizer,
                "with_positions": with_positions,
                "stored": stored,
            },
        )
        store_config = _index.default_object_store_config(
            catalog=self._catalog, table=self
        )

        if partition_desc is not None:
            return _index.rename_summary_key(
                _index.build_partition_index(
                    "text",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=partition_desc,
                    config=config,
                    store_config=store_config,
                    rebuild=rebuild,
                ),
                "text_column",
            )

        if partitions is not None:
            return _index.rename_summary_key(
                _index.build_partition_index(
                    "text",
                    table_name=self.name,
                    namespace=self.namespace,
                    partition_desc=self._partition_desc(partitions),
                    config=config,
                    store_config=store_config,
                    rebuild=rebuild,
                ),
                "text_column",
            )

        return _index.rename_summary_key(
            _index.build_table_index(
                "text",
                table_name=self.name,
                namespace=self.namespace,
                configs=[config],
                store_config=store_config,
                rebuild=rebuild,
            ),
            "text_column",
        )

    def _index_configs(self, kind: str) -> list[dict[str, Any]]:
        """Parse a ``{kind}_index_columns`` property into config dicts.

        Uses the kind's native parser as the single source of truth, so
        Python and Rust never disagree on the schema.
        """
        return _index.table_index_configs(self, kind)

    def _vector_configs(self) -> list[VectorIndexConfig]:
        """Parse the ``vector_index_columns`` property into config dicts."""
        return self._index_configs("vector")

    def _text_configs(self) -> list[dict[str, Any]]:
        """Parse the ``text_index_columns`` property into config dicts."""
        return self._index_configs("text")

    def _require_index_writable(self) -> None:
        """Validate write-time automatic indexes against the table.

        Vector indexes are deferred and are not validated/built on data writes;
        the worker or an explicit build owns their publication. This pre-write
        check only protects configured indexes maintained inline, currently
        text, so an index failure cannot block a native data commit.
        """
        for kind in _index.configured_index_kinds(self.properties):
            if kind != "text" or _index.find_index_kind_spec(kind) is None:
                continue
            configs = self._index_configs(kind)
            if configs:
                _index.validate_index_configs(
                    kind, configs, self.schema, self.primary_keys
                )

    def _partition_desc(self, partitions: Mapping[str, str]) -> str:
        """Construct the partition descriptor in the table's partition order."""
        part_cols = self.partition_by
        missing = [c for c in part_cols if c not in partitions]
        if missing:
            raise ValueError(f"missing partition columns: {missing}")
        return ",".join(f"{c}={partitions[c]}" for c in part_cols)

    @staticmethod
    def _require_vector_dim(config: Mapping[str, Any]) -> None:
        dim = config.get("dim", 0)
        if dim is None or dim <= 0:
            raise ValueError(f"invalid vector dimension: {dim}")

    def _vector_config_for(self, column: str) -> VectorIndexConfig | None:
        """Return the config dict for ``column``, or ``None`` if not indexed."""
        for cfg in self._vector_configs():
            if cfg["column"] == column:
                return cfg
        return None

    def drop(self, *, if_exists: bool = False) -> None:
        self._catalog.drop_table(self.name, self.namespace, if_exists=if_exists)


class LakeSoulScan:
    """A configured, lazily resolved scan of a LakeSoul table."""

    def __init__(
        self,
        *,
        table: LakeSoulTable,
        partitions: Mapping[str, str],
        columns: tuple[str, ...] | None,
        filter: ds.Expression | None,
        batch_size: int,
        thread_count: int,
        rank: int | None,
        world_size: int | None,
        retain_partition_columns: bool,
        object_store_options: Mapping[str, str],
        _reader_options: Mapping[str, str] | None = None,
        _timestamp: Any = None,
        _time_zone: str | None = None,
        _snapshot: int | None = None,
        _tag: str | None = None,
        _text_score_explicit: bool | None = None,
    ) -> None:
        _validate_scan_runtime_options(
            batch_size=batch_size,
            thread_count=thread_count,
            rank=rank,
            world_size=world_size,
        )
        self._table = table
        self._partitions = dict(partitions)
        self._columns = columns
        self._text_score_explicit = (
            columns is not None and TEXT_SEARCH_SCORE_COLUMN in columns
            if _text_score_explicit is None
            else _text_score_explicit
        )
        self._filter = filter
        self._batch_size = batch_size
        self._thread_count = thread_count
        self._rank = rank
        self._world_size = world_size
        self._retain_partition_columns = retain_partition_columns
        self._object_store_options = dict(object_store_options)
        self._reader_options = dict(_reader_options or {})
        self._timestamp = _timestamp
        self._time_zone = _time_zone
        self._snapshot = _snapshot
        self._tag = _tag

    @property
    def table(self) -> LakeSoulTable:
        return self._table

    @property
    def partitions(self) -> Mapping[str, str]:
        return MappingProxyType(dict(self._partitions))

    @property
    def columns(self) -> tuple[str, ...] | None:
        return self._columns

    @property
    def expression(self) -> ds.Expression | None:
        return self._filter

    @property
    def schema(self) -> pa.Schema:
        scan_config = self._scan_config()
        if self._columns is None:
            return scan_config.schema
        from lakesoul.arrow.dataset import schema_projection

        return schema_projection(scan_config.schema, list(self._columns))

    def select(self, *columns: str | Sequence[str]) -> LakeSoulScan:
        normalized = _normalize_variadic_columns(columns)
        return self._replace(
            columns=normalized,
            _text_score_explicit=(
                normalized is not None and TEXT_SEARCH_SCORE_COLUMN in normalized
            ),
        )

    def filter(self, expression: ds.Expression | None) -> LakeSoulScan:
        return self._replace(filter=_validate_filter(expression))

    def with_partitions(
        self,
        partitions: Mapping[str, str] | None = None,
        **overrides: str,
    ) -> LakeSoulScan:
        merged = dict(self._partitions)
        merged.update(_normalize_string_mapping("partitions", partitions or {}))
        merged.update(_normalize_string_mapping("partitions", overrides))
        return self._replace(partitions=merged)

    def shard(self, rank: int, world_size: int) -> LakeSoulScan:
        return self._replace(rank=rank, world_size=world_size)

    def options(
        self,
        *,
        batch_size: int | None = None,
        thread_count: int | None = None,
        retain_partition_columns: bool | None = None,
        object_store_options: Mapping[str, str] | None = None,
        reader_options: Mapping[str, str] | None = None,
        timestamp: Any = None,
        time_zone: str | None = None,
        snapshot: int | None = None,
        tag: str | None = None,
    ) -> LakeSoulScan:
        updates: dict[str, Any] = {}
        if batch_size is not None:
            updates["batch_size"] = batch_size
        if thread_count is not None:
            updates["thread_count"] = thread_count
        if retain_partition_columns is not None:
            updates["retain_partition_columns"] = retain_partition_columns
        if object_store_options is not None:
            updates["object_store_options"] = (
                self._table.catalog._merge_object_store_options(object_store_options)
            )
        if reader_options is not None:
            updates["_reader_options"] = dict(reader_options)
        if timestamp is not None:
            updates["_timestamp"] = timestamp
        if time_zone is not None:
            updates["_time_zone"] = time_zone
        if snapshot is not None:
            updates["_snapshot"] = int(snapshot)
        if tag is not None:
            updates["_tag"] = tag
        return self._replace(**updates)

    def scan_plan(self) -> tuple[Any, ...]:
        as_of_ms, snapshot_commits = self._time_travel()
        return tuple(
            self._table.catalog._client.get_scan_plan_partitions(
                self._table.name,
                partitions=self._partitions,
                namespace=self._table.namespace,
                as_of_ms=as_of_ms,
                snapshot_commits=snapshot_commits,
            )
        )

    def _time_travel(self) -> tuple[int | None, dict[str, list[Any]] | None]:
        """Resolve the scan's time-travel selection.

        Returns ``(as_of_ms, snapshot_commits)`` where ``snapshot_commits``
        maps a partition description to the commit ids frozen in a snapshot.
        """
        chosen = [
            name
            for name, value in (
                ("timestamp", self._timestamp),
                ("snapshot", self._snapshot),
                ("tag", self._tag),
            )
            if value is not None
        ]
        if len(chosen) > 1:
            raise ValueError(
                f"only one of timestamp, snapshot, tag can be selected, got {chosen}"
            )
        if self._timestamp is not None:
            from lakesoul.time_utils import resolve_timestamp_ms

            return resolve_timestamp_ms(self._timestamp, self._time_zone), None
        if self._time_zone is not None:
            raise ValueError("time_zone requires a timestamp")
        if self._snapshot is None and self._tag is None:
            return None, None

        client = self._table.catalog._client
        snapshot_id = self._snapshot
        if self._tag is not None:
            tag_info = client.get_tag(
                self._table.name, self._tag, namespace=self._table.namespace
            )
            if tag_info is None:
                raise ValueError(
                    f"unknown tag {self._tag!r} on table {self._table.name!r}"
                )
            snapshot_id = tag_info.snapshot_id
        rows = client.list_snapshot_commits(self._table.id, int(snapshot_id))
        if not rows:
            raise ValueError(
                f"unknown snapshot {snapshot_id} on table {self._table.name!r}"
            )
        commits: dict[str, list[Any]] = {}
        for row in rows:
            commits.setdefault(row.partition_desc, []).append(row.commit_id)
        return None, commits

    def to_arrow_dataset(self) -> ds.Dataset:
        self._require_unsupported_text_order("to_arrow_dataset")
        from lakesoul.arrow import lakesoul_dataset

        return lakesoul_dataset(self._scan_config())

    def to_scan_config(self) -> Any:
        self._require_unsupported_text_order("to_scan_config")
        return self._scan_config()

    def _raw_arrow_dataset(self) -> ds.Dataset:
        from lakesoul.arrow import lakesoul_dataset

        return lakesoul_dataset(self._scan_config())

    def _text_order_limit(self) -> int | None:
        """Return the global BM25 top-k limit when ordered text scan is on.

        ``text_search_order_by='true'`` with ``text_search_limit=k`` gives the
        Python scan the same semantics as DataFusion SQL
        ``WHERE text_match(...) ORDER BY text_score(...) DESC LIMIT k``:
        each bucket fetches ``max(10 * k, 100)`` candidates (matching
        ``LakeSoulTextSearchExec``), then the global top-k is sorted by BM25
        score and truncated to ``k``.
        """
        return _text_order_limit_from_options(self._reader_options)

    def _text_order_requested_scores(self) -> bool:
        return (
            str(self._reader_options.get("text_search_scores", "")).strip().lower()
            == "true"
        )

    def _text_keep_score(self) -> bool:
        """Whether the output should retain the reserved BM25 score column."""
        return self._text_order_requested_scores() or self._text_score_explicit

    def _text_output_columns(self) -> tuple[str, ...] | None:
        """Columns the caller asked for, after internal PK/score additions."""
        if self._columns is None:
            return None
        if self._text_keep_score():
            return self._columns
        return tuple(
            column for column in self._columns if column != TEXT_SEARCH_SCORE_COLUMN
        )

    def _text_read_columns(self) -> tuple[str, ...] | None:
        """Projection to read, including PKs and score needed for ordering.

        Ordered scans must read every primary-key column even when the caller
        projected only payload columns: the native verifier needs the PK, and
        the global top-k tie-break sorts by PK ascending.
        """
        if self._columns is None:
            return None
        columns = list(self._columns)
        for primary_key in self._table.primary_keys:
            if primary_key not in columns:
                columns.append(primary_key)
        if TEXT_SEARCH_SCORE_COLUMN not in columns:
            columns.append(TEXT_SEARCH_SCORE_COLUMN)
        return tuple(columns)

    def _ordered_text_table(self) -> pa.Table:
        """Materialize candidates, then apply the SQL-equivalent global top-k."""
        limit = self._text_order_limit()
        if limit is None:
            raise ValueError("ordered text scan was not requested")
        read_columns = self._text_read_columns()
        read_started = time.perf_counter()
        reader = (
            self._raw_arrow_dataset()
            .scanner(
                columns=list(read_columns) if read_columns is not None else None,
                filter=self._filter,
            )
            .to_reader()
        )
        try:
            table = reader.read_all()
        finally:
            # Empty ordered results otherwise leave the native reader (and its
            # index leases / metadata pool connections) alive until GC.
            reader.close()
        read_ms = (time.perf_counter() - read_started) * 1000.0
        candidate_rows = table.num_rows
        sort_started = time.perf_counter()
        sorting: list[tuple[str, str]] = [(TEXT_SEARCH_SCORE_COLUMN, "descending")]
        for primary_key in self._table.primary_keys:
            if primary_key in table.column_names:
                sorting.append((primary_key, "ascending"))
        table = table.sort_by(sorting).slice(0, limit)
        sort_ms = (time.perf_counter() - sort_started) * 1000.0
        if os.environ.get("LAKESOUL_TEXT_SEARCH_PROFILE"):
            print(
                f"python_text_scan candidates={candidate_rows} output={table.num_rows} read_ms={read_ms:.3f} sort_ms={sort_ms:.3f}",
                file=sys.stderr,
                flush=True,
            )
        wanted = self._text_output_columns()
        if wanted is not None:
            table = table.select(list(wanted))
        elif (
            not self._text_keep_score()
            and TEXT_SEARCH_SCORE_COLUMN in table.column_names
        ):
            table = table.drop([TEXT_SEARCH_SCORE_COLUMN])
        return table

    def to_reader(self) -> pa.RecordBatchReader:
        if self._text_order_limit() is not None:
            table = self._ordered_text_table()
            return pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
        return (
            self.to_arrow_dataset()
            .scanner(
                columns=list(self._columns) if self._columns is not None else None,
                filter=self._filter,
            )
            .to_reader()
        )

    def to_batches(self) -> Any:
        if self._text_order_limit() is not None:
            return self._ordered_text_table().to_batches()
        return self.to_arrow_dataset().to_batches(
            columns=list(self._columns) if self._columns is not None else None,
            filter=self._filter,
        )

    def to_arrow_table(self) -> pa.Table:
        if self._text_order_limit() is not None:
            return self._ordered_text_table()
        return self.to_arrow_dataset().to_table(
            columns=list(self._columns) if self._columns is not None else None,
            filter=self._filter,
        )

    def _require_unsupported_text_order(self, method: str) -> None:
        if self._text_order_limit() is not None:
            raise ValueError(
                f"text_search_order_by is not supported for {method}(); use "
                "to_arrow_table(), to_batches(), to_reader() or to_daft()"
            )

    def to_ray(self) -> Any:
        self._require_unsupported_text_order("to_ray")
        from lakesoul.ray.read_lakesoul import read_lakesoul

        return read_lakesoul(self)

    def to_daft(self) -> Any:
        from lakesoul.daft import _require_daft, read_lakesoul

        # Resolve the optional dependency before inspecting scan state: callers
        # may invoke this method with a placeholder object, and the documented
        # failure is the lakesoul[daft] install hint, not an attribute error.
        _require_daft()
        limit = self._text_order_limit()
        if limit is not None:
            from daft import col

            from lakesoul.daft.source import LakeSoulDataSource

            read_columns = self._text_read_columns()
            dataframe = LakeSoulDataSource(
                self._scan_config(),
                columns=read_columns,
                partition_columns=self._table.partition_by,
            ).read()
            sorting = [col(TEXT_SEARCH_SCORE_COLUMN)]
            descending = [True]
            for primary_key in self._table.primary_keys:
                if primary_key in dataframe.column_names:
                    sorting.append(col(primary_key))
                    descending.append(False)
            dataframe = dataframe.sort(sorting, desc=descending).limit(limit)
            wanted = self._text_output_columns()
            if wanted is not None:
                dataframe = dataframe.select(*wanted)
            elif not self._text_keep_score():
                dataframe = dataframe.exclude(TEXT_SEARCH_SCORE_COLUMN)
            return dataframe
        return read_lakesoul(self)

    def to_torch(self) -> Any:
        self._require_unsupported_text_order("to_torch")
        from lakesoul.torch import Dataset

        return Dataset(self)

    def to_huggingface(self) -> Any:
        self._require_unsupported_text_order("to_huggingface")
        from lakesoul.huggingface import from_lakesoul

        return from_lakesoul(self)

    def _resolved_reader_options(self) -> dict[str, str]:
        """Merge table index params into reader options at scan time.

        When a vector search is requested (``vector_search_query`` present),
        this auto-fills the search column (from the single indexed column),
        the metric, and the top_k/nprobe defaults from the table's
        ``vector_index_columns`` property, so the Rust reader uses the
        table's metric instead of a hardcoded L2 and the caller doesn't have
        to repeat the column.

        A ``text_search_query`` is handled the same way against
        ``text_index_columns``: the column and the top_k default are filled
        in from the table property.
        """
        reader_options = dict(self._reader_options)
        # CDC tables: the native reader drops delete tombstones after the
        # merge-on-read merge, so forward the configured change column. Use
        # the same canonical property parser as write/maintenance/SQL so the
        # reader's CDC proof identity cannot drift from the builder's; legacy
        # `cdc_change_column` is intentionally not honoured.
        cdc_column = _index.text_cdc_column_from_properties(self._table.properties)
        if cdc_column:
            reader_options.setdefault("cdc_column", cdc_column)
        # Blob columns are materialized by the native reader; forward the
        # table's property unless the caller overrides it.
        blob_columns = self._table._blob_columns_option()
        if blob_columns is not None:
            reader_options.setdefault("blob_columns", blob_columns)
        if "vector_search_query" in reader_options:
            self._resolve_vector_search_options(reader_options)
        if "text_search_query" in reader_options:
            self._resolve_text_search_options(reader_options)
        return reader_options

    def _resolve_vector_search_options(self, reader_options: dict[str, str]) -> None:
        configs = self._table._vector_configs()
        if not configs:
            return
        column = reader_options.get("vector_search_column")
        if column is None:
            if len(configs) == 1:
                column = configs[0]["column"]
            else:
                raise ValueError(
                    "multiple vector columns are indexed; "
                    "set 'vector_search_column' explicitly"
                )
            reader_options["vector_search_column"] = column
        cfg = next((c for c in configs if c["column"] == column), None)
        if cfg is not None:
            reader_options.setdefault("vector_search_metric", cfg.get("metric", "L2"))
        reader_options.setdefault("vector_search_top_k", "10")
        reader_options.setdefault("vector_search_nprobe", "64")

    def _resolve_text_search_options(self, reader_options: dict[str, str]) -> None:
        configs = self._table._text_configs()
        if not configs:
            raise ValueError(
                "text search requires a text_index_columns property; "
                "create the table with text_index=[...] to enable it"
            )
        column = reader_options.get("text_search_column")
        if column is None:
            if len(configs) == 1:
                column = configs[0]["column"]
            else:
                raise ValueError(
                    "multiple text columns are indexed; "
                    "set 'text_search_column' explicitly"
                )
            reader_options["text_search_column"] = column
        limit = _text_order_limit_from_options(reader_options)
        if limit is None:
            reader_options.pop("text_search_order_by", None)
            reader_options.setdefault("text_search_top_k", "10")
            return
        # Mirror LakeSoulTextSearchExec: every bucket takes
        # max(10 * LIMIT, 100) candidates, then the global top-k is selected
        # by BM25 score.  Scores are required to sort globally.
        reader_options["text_search_order_by"] = "true"
        reader_options["text_search_limit"] = str(limit)
        reader_options["text_search_scores"] = "true"
        reader_options["text_search_verify"] = "true"
        reader_options["text_search_top_k"] = str(max(10 * limit, 100))
        cfg = next((c for c in configs if c.get("column") == column), None)
        if cfg is not None:
            # The native reader enables the exact-cover index-only fast
            # path only when the index header matches this analyzer and a
            # single split covers the bucket's only active data file.
            reader_options["text_search_index_only"] = "true"
            reader_options["text_search_expected_tokenizer"] = str(
                cfg.get("tokenizer", "jieba")
            )
            reader_options["text_search_expected_positions"] = str(
                bool(cfg.get("with_positions", True))
            ).lower()
            reader_options["text_search_expected_stored"] = str(
                bool(cfg.get("stored", False))
            ).lower()

    def _scan_config(self) -> Any:
        from lakesoul.arrow import LakeSoulScanConfig

        client = self._table.catalog._client
        schema, partition_schema = client.get_schemas_by_table_name(
            self._table.name,
            namespace=self._table.namespace,
            retain_partition_columns=self._retain_partition_columns,
        )
        reader_options = self._resolved_reader_options()
        if _text_search_uses_scores(reader_options):
            schema = _with_text_score_column(schema)
        if reader_options.get("vector_search_order_by") == "true":
            schema = _with_vector_distance_column(schema)
        # Ordering/limit are applied after the candidate scan, above the
        # per-bucket readers; the native reader only sees the candidate budget
        # and score/verify options.
        reader_options.pop("text_search_order_by", None)
        reader_options.pop("text_search_limit", None)
        return LakeSoulScanConfig(
            table_name=self._table.name,
            namespace=self._table.namespace,
            schema=schema,
            partition_schema=partition_schema,
            scan_partitions=self.scan_plan(),
            partitions=dict(self._partitions),
            filter=self._filter,
            object_store_options=dict(self._object_store_options),
            table_path=self._table.path,
            batch_size=self._batch_size,
            thread_count=self._thread_count,
            rank=self._rank,
            world_size=self._world_size,
            reader_options=reader_options,
        )

    def _replace(self, **updates: Any) -> LakeSoulScan:
        values = {
            "table": self._table,
            "partitions": self._partitions,
            "columns": self._columns,
            "filter": self._filter,
            "batch_size": self._batch_size,
            "thread_count": self._thread_count,
            "rank": self._rank,
            "world_size": self._world_size,
            "retain_partition_columns": self._retain_partition_columns,
            "object_store_options": self._object_store_options,
            "_reader_options": self._reader_options,
            "_timestamp": self._timestamp,
            "_time_zone": self._time_zone,
            "_snapshot": self._snapshot,
            "_tag": self._tag,
            "_text_score_explicit": self._text_score_explicit,
        }
        values.update(updates)
        # A score-requesting scan must read the reserved score column; add it
        # to an explicit projection so it survives schema projection.
        options = values.get("_reader_options") or {}
        columns = values.get("columns")
        if (
            _text_search_uses_scores(options)
            and columns is not None
            and TEXT_SEARCH_SCORE_COLUMN not in columns
        ):
            values["columns"] = (*columns, TEXT_SEARCH_SCORE_COLUMN)
        # The index distance is a reserved column too: a scan that ranks by it
        # must read it, so add it to an explicit projection to survive schema
        # projection.
        if (
            options.get("vector_search_order_by") == "true"
            and values.get("columns") is not None
            and VECTOR_DISTANCE_COLUMN not in values["columns"]
        ):
            values["columns"] = (*values["columns"], VECTOR_DISTANCE_COLUMN)
        return LakeSoulScan(**values)


_TEXT_ORDER_TRUE = frozenset({"true", "1", "yes", "score", "score_desc"})
_TEXT_ORDER_FALSE = frozenset({"", "false", "0", "no"})


def _text_order_limit_from_options(options: Mapping[str, Any]) -> int | None:
    """Validate ordered-text options and return the top-k limit, if enabled.

    Shared by ``LakeSoulScan._text_order_limit`` and
    ``LakeSoulScan._resolve_text_search_options`` so explicit ``false`` values
    are treated as disabled in both places.
    """
    order_by = options.get("text_search_order_by")
    normalized = "" if order_by is None else str(order_by).strip().lower()
    if normalized in _TEXT_ORDER_FALSE:
        if "text_search_limit" in options:
            raise ValueError("text_search_limit requires text_search_order_by='true'")
        return None
    if normalized not in _TEXT_ORDER_TRUE:
        raise ValueError(
            "text_search_order_by must be 'true' (or 'score_desc') or 'false', "
            f"got {order_by!r}"
        )
    limit_raw = options.get("text_search_limit")
    if limit_raw is None:
        raise ValueError(
            "text_search_order_by requires text_search_limit; it has the "
            "same meaning as SQL LIMIT for ORDER BY text_score DESC"
        )
    if isinstance(limit_raw, bool):
        raise ValueError(
            f"text_search_limit must be a positive integer, got {limit_raw!r}"
        )
    try:
        limit = int(str(limit_raw).strip())
    except (TypeError, ValueError) as error:
        raise ValueError(
            f"text_search_limit must be a positive integer, got {limit_raw!r}"
        ) from error
    if limit < 1:
        raise ValueError(f"text_search_limit must be >= 1, got {limit_raw!r}")
    return limit


def _text_search_uses_scores(options: Mapping[str, Any]) -> bool:
    """Whether the Python scan must read BM25 scores internally.

    Scores are needed either when the caller asks for
    ``__lakesoul_text_score`` or when the scan globally orders by BM25; the
    ordering path hides the internal score column again unless requested.
    """
    if str(options.get("text_search_scores", "")).strip().lower() == "true":
        return True
    return str(options.get("text_search_order_by", "")).strip().lower() in {
        "true",
        "1",
        "yes",
        "score",
        "score_desc",
    }


def _with_text_score_column(schema: pa.Schema) -> pa.Schema:
    """Append the reserved BM25 score column to a scan schema."""
    if TEXT_SEARCH_SCORE_COLUMN in schema.names:
        return schema
    return schema.append(pa.field(TEXT_SEARCH_SCORE_COLUMN, pa.float32(), True))


def _with_vector_distance_column(schema: pa.Schema) -> pa.Schema:
    """Append the reserved index-distance column to a scan schema."""
    if VECTOR_DISTANCE_COLUMN in schema.names:
        return schema
    return schema.append(pa.field(VECTOR_DISTANCE_COLUMN, pa.float32(), False))


def _validate_string_mapping(name: str, value: Mapping[str, str]) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{name} must be a mapping")
    result = dict(value)
    if any(not isinstance(k, str) or not isinstance(v, str) for k, v in result.items()):
        raise TypeError(f"{name} must contain only string keys and values")
    return result


def _normalize_string_mapping(name: str, value: Mapping[str, Any]) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{name} must be a mapping")
    result = {}
    for k, v in value.items():
        if not isinstance(k, str):
            raise TypeError(f"{name} keys must be strings")
        result[k] = str(v)
    return result


def _normalize_optional_columns(
    columns: Sequence[str] | str | None,
) -> tuple[str, ...] | None:
    if columns is None:
        return None
    if isinstance(columns, str):
        values = (columns,)
    elif isinstance(columns, Sequence):
        values = tuple(columns)
    else:
        raise TypeError("columns must be a string or a sequence of strings")
    if any(not isinstance(column, str) or not column for column in values):
        raise TypeError("columns must contain non-empty strings")
    if len(values) != len(set(values)):
        raise ValueError("columns must not contain duplicate values")
    return values


def _normalize_variadic_columns(
    columns: tuple[str | Sequence[str], ...],
) -> tuple[str, ...] | None:
    if len(columns) == 1 and not isinstance(columns[0], str):
        return _normalize_optional_columns(columns[0])
    return _normalize_optional_columns(columns)  # ty: ignore


def _validate_filter(expression: ds.Expression | None) -> ds.Expression | None:
    if expression is not None and not isinstance(expression, ds.Expression):
        raise TypeError("filter must be a pyarrow.dataset.Expression")
    return expression


def _validate_scan_runtime_options(
    *,
    batch_size: int,
    thread_count: int,
    rank: int | None,
    world_size: int | None,
) -> None:
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size <= 0
    ):
        raise ValueError(
            f"batch_size must be a positive integer; {batch_size} is invalid"
        )
    if (
        isinstance(thread_count, bool)
        or not isinstance(thread_count, int)
        or thread_count < 0
    ):
        raise ValueError(
            f"thread_count must be a non-negative integer; {thread_count} is invalid"
        )
    if rank is None and world_size is None:
        return
    if rank is None or world_size is None:
        raise ValueError("rank and world_size must be both set or both unset")
    if isinstance(rank, bool) or not isinstance(rank, int) or rank < 0:
        raise ValueError(f"rank must be a non-negative integer; {rank} is invalid")
    if (
        isinstance(world_size, bool)
        or not isinstance(world_size, int)
        or world_size <= 0
    ):
        raise ValueError(
            f"world_size must be a positive integer; {world_size} is invalid"
        )
    if rank >= world_size:
        raise ValueError(f"rank {rank} is out of range; world_size = {world_size}")


def _case_fold_identifier(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise TypeError("identifier must be a non-empty string")
    return value.translate(_ASCII_LOWER_TRANS)


def _case_fold_columns(name: str, columns: Sequence[str]) -> tuple[str, ...]:
    if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence):
        raise TypeError(f"{name} must be a sequence of strings")
    values = tuple(_case_fold_identifier(column) for column in columns)
    if len(values) != len(set(values)):
        raise ValueError(f"{name} must not contain duplicate columns")
    return values


def _case_fold_schema(schema: pa.Schema) -> pa.Schema:
    fields = []
    names = []
    for field in schema:
        name = _case_fold_identifier(field.name)
        fields.append(
            pa.field(
                name,
                field.type,
                nullable=field.nullable,
                metadata=field.metadata,
            )
        )
        names.append(name)
    if len(names) != len(set(names)):
        raise ValueError("schema must not contain duplicate columns after case folding")
    return pa.schema(fields, metadata=schema.metadata)


def _make_primary_keys_non_nullable(
    schema: pa.Schema,
    primary_keys: Sequence[str],
) -> pa.Schema:
    primary_key_set = set(primary_keys)
    if not primary_key_set:
        return schema
    fields = [
        pa.field(
            field.name,
            field.type,
            nullable=False if field.name in primary_key_set else field.nullable,
            metadata=field.metadata,
        )
        for field in schema
    ]
    return pa.schema(fields, metadata=schema.metadata)


def _validate_hash_bucket_num(hash_bucket_num: int) -> None:
    if (
        isinstance(hash_bucket_num, bool)
        or not isinstance(hash_bucket_num, int)
        or hash_bucket_num <= 0
    ):
        raise ValueError("hash_bucket_num must be greater than zero")


def _validate_columns(name: str, columns: Sequence[str], schema: pa.Schema) -> None:
    if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence):
        raise TypeError(f"{name} must be a sequence of strings")
    schema_names = set(schema.names)
    values = tuple(columns)
    if any(not isinstance(column, str) or not column for column in values):
        raise TypeError(f"{name} must contain non-empty strings")
    if len(values) != len(set(values)):
        raise ValueError(f"{name} must not contain duplicate columns")
    for column in values:
        if column not in schema_names:
            raise ValueError(f"{name} column not in schema: {column}")


_BLOB_MODES = {"auto", "inline", "external"}


def _validate_blob_columns_property(raw: Any, schema: pa.Schema) -> None:
    """Validate the ``blob_columns`` table property against the schema."""
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ValueError("blob_columns property is not valid JSON") from error
    else:
        parsed = raw
    if not isinstance(parsed, dict):
        raise TypeError("blob_columns property must be a JSON object")
    schema_names = set(schema.names)
    for column, policy in parsed.items():
        if column not in schema_names:
            raise ValueError(
                f"blob_columns references a column not in the schema: {column!r}"
            )
        if not isinstance(policy, dict):
            raise TypeError(f"blob policy for {column!r} must be a JSON object")
        mode = policy.get("mode", "auto")
        if mode not in _BLOB_MODES:
            raise ValueError(
                f"blob mode for {column!r} must be auto|inline|external, got {mode!r}"
            )
        for key in ("inline_threshold", "pack_target_bytes"):
            value = policy.get(key)
            if value is not None and (not isinstance(value, int) or value < 0):
                raise ValueError(
                    f"blob {key} for {column!r} must be a non-negative integer"
                )


def _parse_table_properties(properties: str) -> dict[str, Any]:
    if not properties:
        return {}
    try:
        value = json.loads(properties)
    except json.JSONDecodeError as error:
        raise ValueError("LakeSoul table properties are not valid JSON") from error
    if not isinstance(value, dict):
        raise ValueError("LakeSoul table properties must be a JSON object")
    return value


def _default_object_store_config(
    catalog: LakeSoulCatalog,
    table: LakeSoulTable,
) -> dict:
    """Build store_config dict for an index build from table/catalog info."""
    return _index.default_object_store_config(catalog=catalog, table=table)


def _normalize_vector_index(value: Any) -> list[dict[str, Any]]:
    """Normalize a ``vector_index`` argument into a list of config dicts."""
    return _index.normalize_index_configs("vector", value)


def _parse_vector_index_configs(value: str) -> list[VectorIndexConfig]:
    """Parse a ``vector_index_columns`` property value via the Rust parser."""
    return _index.parse_index_configs("vector", value)


def _validate_vector_index_configs(
    configs: Sequence[Mapping[str, Any]],
    schema: pa.Schema,
    primary_keys: Sequence[str],
) -> None:
    """Validate a table can support the configured vector index.

    Mirrors the native builder's requirements: at least one non-null
    primary-key column, whose ``arrow-row`` encoding forms the index key
    (any scalar type is accepted, and composite keys use every listed
    column), and Float32 vector columns whose ``FixedSizeList`` size matches
    the configured ``dim``. Raises ``ValueError`` so callers fail before
    creating metadata or invoking an explicit vector build.
    """
    if not configs:
        return
    if not primary_keys:
        raise ValueError(
            "a vector index requires an id column: pass primary_keys=[...] "
            "when creating a table with vector_index (the index maps "
            "search results to primary key values)"
        )
    for pk_column in primary_keys:
        pk_index = schema.get_field_index(pk_column)
        if pk_index < 0:
            raise ValueError(
                f"vector index primary key '{pk_column}' not found in table "
                f"schema (columns: {list(schema.names)})"
            )
    for cfg in configs:
        column = cfg["column"]
        index = schema.get_field_index(column)
        if index < 0:
            raise ValueError(
                f"vector index column '{column}' not found in table schema "
                f"(columns: {list(schema.names)})"
            )
        dtype = schema.field(index).type
        if pa.types.is_fixed_size_list(dtype):
            element_type = dtype.value_type
            list_size: int | None = dtype.list_size
        elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
            element_type = dtype.value_type
            list_size = None
        else:
            raise ValueError(
                f"vector index column '{column}' must be FixedSizeList<Float32> "
                f"or List<Float32>, got {dtype}"
            )
        if not pa.types.is_float32(element_type):
            raise ValueError(
                f"vector index column '{column}' must hold Float32 values, "
                f"got {element_type}"
            )
        if list_size is not None and list_size != cfg["dim"]:
            raise ValueError(
                f"vector index column '{column}': configured dim {cfg['dim']} "
                f"does not match schema FixedSizeList size {list_size}"
            )
        # RaBitQ estimator kernels cover 1..=9 total bits (0..=8 ex-code
        # bits); dedicated SIMD kernels exist for 1/3/7 and the generic
        # AVX-512 path handles the other widths.
        total_bits = cfg.get("total_bits", 7)
        if not isinstance(total_bits, int) or not 1 <= total_bits <= 9:
            raise ValueError(
                f"vector index column '{column}': total_bits must be in 1..=9 "
                f"(got {cfg.get('total_bits')})"
            )
        sample_per_centroid = cfg.get("sample_per_centroid", 64)
        if (
            isinstance(sample_per_centroid, bool)
            or not isinstance(sample_per_centroid, int)
            or not 1 <= sample_per_centroid <= 4096
        ):
            raise ValueError(
                f"vector index column '{column}': sample_per_centroid must be "
                f"in 1..=4096 (got {cfg.get('sample_per_centroid')!r})"
            )
        rotator = str(cfg.get("rotator_type", "FhtKac")).upper()
        if rotator not in ("FHTKAC", "FHT", "MATRIX"):
            raise ValueError(
                f"vector index column '{column}': rotator_type must be 'FhtKac' "
                f"or 'Matrix' (got {cfg.get('rotator_type')!r})"
            )
        if rotator == "MATRIX" and int(cfg["dim"]) % 16 != 0:
            # The Matrix rotator's SIMD kernel asserts an aligned dimension;
            # reject it here instead of letting the native build panic.
            raise ValueError(
                f"vector index column '{column}': rotator_type 'Matrix' "
                f"requires dim to be a multiple of 16 (got {cfg['dim']})"
            )


__all__ = [
    "LakeSoulCatalog",
    "LakeSoulScan",
    "LakeSoulTable",
    "PostgresMetadataConfig",
    "TableWriteConfig",
]
