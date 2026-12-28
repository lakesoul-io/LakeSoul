# SPDX-FileCopyrightText: 2023 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import collections
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Sequence
from urllib.parse import urlparse

import pyarrow

from lakesoul._lib._metadata import _NativeMetadataClient
from lakesoul._lib._utils import _schema_from_metadata_str
from lakesoul.exceptions import MetadataError, TableNotFoundError
from lakesoul.redaction import REDACTED, redact_uri

from .const import PARAM_DELIM, DaoType
from .generated.entity_pb2 import (
    DataCommitInfo,
    JniWrapper,
    Namespace,
    PartitionInfo,
    SnapshotCommitInfo,
    SnapshotInfo,
    SnapshotTagInfo,
    TableInfo,
    TableNameId,
    Uuid,
)


@dataclass(frozen=True, slots=True)
class PostgresMetadataConfig:
    """PostgreSQL metadata connection settings."""

    url: str
    username: str
    password: str
    secondary_url: str | None = None
    max_retry: int = 3

    def primary_config(self) -> str:
        return _pg_config_from_url(self.url, self.username, self.password)

    def secondary_config(self) -> str | None:
        if self.secondary_url is None:
            return None
        return _pg_config_from_url(self.secondary_url, self.username, self.password)

    def __repr__(self) -> str:
        secondary_url = (
            redact_uri(self.secondary_url) if self.secondary_url is not None else None
        )
        return (
            f"{type(self).__name__}(url={redact_uri(self.url)!r}, "
            f"username={self.username!r}, password={REDACTED!r}, "
            f"secondary_url={secondary_url!r}, max_retry={self.max_retry!r})"
        )


def _pg_config_from_url(url: str, username: str, password: str) -> str:
    if not isinstance(url, str) or not url:
        raise ValueError("PostgreSQL url must not be empty")
    if not isinstance(username, str) or not username:
        raise ValueError("PostgreSQL username must not be empty")
    if not isinstance(password, str) or not password:
        raise TypeError("PostgreSQL password must be a string")

    parsed_url = url[5:] if url.startswith("jdbc:") else url
    parsed = urlparse(parsed_url)
    if parsed.scheme not in {"postgresql", "postgres"}:
        raise ValueError("PostgreSQL url must use postgresql or jdbc:postgresql")
    if not parsed.hostname:
        raise ValueError("PostgreSQL url must include a host")
    dbname = parsed.path.lstrip("/")
    if not dbname:
        raise ValueError("PostgreSQL url must include a database name")
    return (
        f"host={parsed.hostname} "
        f"port={parsed.port or 5432} "
        f"dbname={dbname} "
        f"user={username} "
        f"password={password}"
    )


@dataclass
class LakeSoulScanPlanPartition:
    files: list[str]
    primary_keys: list[str]
    bucket_id: int = 0
    partition_info: list[tuple[str, str]] = field(default_factory=list)
    # Top-level columns physically present in each active file, known only when
    # the table declares text indexes. An absent file entry means "unknown".
    file_exist_cols: dict[str, tuple[str, ...]] = field(default_factory=dict)


def _table_declares_text_index(properties: object) -> bool:
    """Whether table properties configure at least one text index column."""
    if not isinstance(properties, str):
        return False
    try:
        parsed = json.loads(properties or "{}")
    except json.JSONDecodeError:
        return False
    return isinstance(parsed, Mapping) and bool(parsed.get("text_index_columns"))


def _partition_desc_to_info(partition_desc: str) -> list[tuple[str, str]]:
    if not partition_desc or partition_desc == "-5":
        return []
    partition_info: list[tuple[str, str]] = []
    for part in partition_desc.split(","):
        key, sep, value = part.partition("=")
        if not sep:
            raise ValueError(f"invalid partition desc: {partition_desc!r}")
        partition_info.append((key, value))
    return partition_info


def _partitions_to_metadata_str(
    schema: pyarrow.Schema, partitions: Mapping[str, list[str]] | None
) -> str:
    partitions = partitions or {}
    schema_names = set(schema.names)
    range_partitions: list[str] = partitions.get("range", [])
    hash_partitions: list[str] = partitions.get("hash", [])

    for col in range_partitions + hash_partitions:
        if col not in schema_names:
            raise ValueError(f"partition column not in schema: {col}")

    return f"{','.join(range_partitions)};{','.join(hash_partitions)}"


class NativeMetadataClient:
    def __init__(
        self,
        config: str,
        secondary_config: str | None = None,
        max_retry: int = 3,
    ) -> None:
        self._inner = _NativeMetadataClient(config, secondary_config, max_retry)

    @classmethod
    def _from_inner(cls, inner: _NativeMetadataClient) -> "NativeMetadataClient":
        client = cls.__new__(cls)
        client._inner = inner
        return client

    @classmethod
    def from_env(cls) -> "NativeMetadataClient":
        return cls._from_inner(_NativeMetadataClient.from_env())

    def create_table(
        self,
        table_name: str,
        *,
        namespace: str = "default",
        table_path: str | Path,
        table_schema: pyarrow.Schema,
        properties: Mapping[str, str] | None = None,
        partitions: Mapping[str, list[str]] | None = None,
        domain: str = "public",
    ):
        args = (
            table_name,
            namespace,
            str(table_path),
            table_schema,
            json.dumps(dict(properties or {}), separators=(",", ":")),
            _partitions_to_metadata_str(table_schema, partitions),
            domain,
        )
        self._inner.create_table(*args)

    def drop_table(self, table_name: str, namespace: str = "default"):
        self._inner.drop_table(table_name, namespace)

    def commit_data_files(
        self,
        table_name: str,
        namespace: str,
        files: list[tuple[str, str, int, list[str]]],
    ) -> None:
        self._inner.commit_data_files(table_name, namespace, files)

    def _query(self, query_type: int, params: Sequence[str]) -> JniWrapper | None:
        joined_params = PARAM_DELIM.join(params)
        bytes = self._inner.exec_query(query_type, joined_params)
        ret = None
        if len(bytes) > 0:
            wrapper = JniWrapper()
            wrapper.ParseFromString(bytes)
            ret = wrapper
        return ret

    def exec_update(self, update_type: int, params: Sequence[str]) -> int:
        """Run a coded update DAO and return the affected row count."""
        joined = PARAM_DELIM.join(str(item) for item in params)
        return int(self._inner.exec_update(update_type, joined))

    def select_table_info_by_table_name(
        self,
        table_name: str,
        namespace: str,
    ) -> TableInfo:
        wrapper = self._query(
            DaoType.SelectTableInfoByTableNameAndNameSpace,
            [table_name, namespace],
        )
        if wrapper and wrapper.table_info:
            return wrapper.table_info[0]
        raise TableNotFoundError(
            f"table {table_name} is not found in namespace {namespace}"
        )

    def get_partition_info_by_table_id(
        self,
        table_id: str,
    ) -> Sequence[PartitionInfo]:
        wrapper = self._query(DaoType.ListPartitionByTableId, [table_id])
        if wrapper:
            return wrapper.partition_info
        return []

    def get_partition_info_by_table_id_and_desc(
        self,
        table_id: str,
        desc: str,
    ) -> Sequence[PartitionInfo]:
        wrapper = self._query(DaoType.ListPartitionByTableIdAndDesc, [table_id, desc])
        if wrapper:
            return wrapper.partition_info
        return []

    def list_data_commit_info(
        self,
        table_id: str,
        partition_desc: str,
        commit_id_list: Sequence[Uuid],
    ) -> Sequence[DataCommitInfo]:
        joined_commit_id = ""
        for commit_id in commit_id_list:
            joined_commit_id += "{:016x}{:016x}".format(commit_id.high, commit_id.low)
        wrapper = self._query(
            DaoType.ListDataCommitInfoByTableIdAndPartitionDescAndCommitList,
            [table_id, partition_desc, joined_commit_id],
        )
        if wrapper:
            return wrapper.data_commit_info
        return []

    def dao_list_namespaces(
        self,
    ) -> Sequence[Namespace]:
        wrapper = self._query(DaoType.ListNamespaces, [])
        if wrapper:
            return wrapper.namespace
        return []

    def list_table_name_ids_by_namespace(
        self,
        namespace: str,
    ) -> Sequence[TableNameId]:
        wrapper = self._query(DaoType.ListTableNameByNamespace, [namespace])
        if wrapper:
            return wrapper.table_name_id
        return []

    def get_table_info_by_name(
        self,
        table_name: str,
        namespace: str,
    ) -> TableInfo:
        return self.select_table_info_by_table_name(table_name, namespace)

    def list_namespaces(self) -> tuple[str, ...]:
        return tuple(namespace.namespace for namespace in self.dao_list_namespaces())

    def list_tables(
        self,
        namespace: str = "default",
    ) -> tuple[str, ...]:
        return tuple(
            table_name_id.table_name
            for table_name_id in self.list_table_name_ids_by_namespace(namespace)
        )

    def get_all_partition_info(
        self,
        table_id: str,
    ) -> Sequence[PartitionInfo]:
        return self.get_partition_info_by_table_id(table_id)

    def create_snapshot(
        self,
        table_name: str,
        description: str = "",
        namespace: str = "default",
        as_of_ms: int | None = None,
    ) -> SnapshotInfo:
        """Freeze per-partition versions into a new snapshot.

        With ``as_of_ms`` (Unix milliseconds) the frozen version of each
        partition is the latest one committed at or before that instant;
        otherwise the current versions are frozen.
        """
        table_info = self.get_table_info_by_name(table_name, namespace)
        if as_of_ms is None:
            partitions = self.get_all_partition_info(table_info.table_id)
            if not any(partition.snapshot for partition in partitions):
                raise ValueError(
                    f"cannot create a snapshot of empty table {table_name!r}"
                )
            dao_type = DaoType.CreateSnapshot
            params = [table_info.table_id, description]
        else:
            partitions = self.get_all_partition_info_as_of(
                table_info.table_id, int(as_of_ms)
            )
            if not partitions:
                raise ValueError(
                    f"no data was committed at or before {as_of_ms} in {table_name!r}"
                )
            dao_type = DaoType.CreateSnapshotAsOf
            params = [table_info.table_id, description, str(int(as_of_ms))]
        wrapper = self._query(dao_type, params)
        if not wrapper or not wrapper.snapshot_info:
            raise MetadataError("failed to create snapshot")
        return wrapper.snapshot_info[0]

    def list_snapshots(
        self,
        table_name: str,
        namespace: str = "default",
    ) -> Sequence[SnapshotInfo]:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(DaoType.ListSnapshotsByTableId, [table_info.table_id])
        return list(wrapper.snapshot_info) if wrapper else []

    def list_snapshot_commits(
        self,
        table_id: str,
        snapshot_id: int,
    ) -> Sequence[SnapshotCommitInfo]:
        wrapper = self._query(
            DaoType.ListSnapshotCommitsBySnapshot,
            [table_id, str(int(snapshot_id))],
        )
        return list(wrapper.snapshot_commit_info) if wrapper else []

    def drop_snapshot(
        self,
        table_name: str,
        snapshot_id: int,
        namespace: str = "default",
    ) -> bool:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(
            DaoType.DropSnapshot, [table_info.table_id, str(int(snapshot_id))]
        )
        return bool(wrapper and wrapper.snapshot_info)

    def create_tag(
        self,
        table_name: str,
        tag: str,
        snapshot_id: int,
        namespace: str = "default",
    ) -> SnapshotTagInfo:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(
            DaoType.CreateTag, [table_info.table_id, tag, str(int(snapshot_id))]
        )
        if not wrapper or not wrapper.snapshot_tag_info:
            raise MetadataError("failed to create tag")
        return wrapper.snapshot_tag_info[0]

    def list_tags(
        self,
        table_name: str,
        namespace: str = "default",
    ) -> Sequence[SnapshotTagInfo]:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(DaoType.ListTagsByTableId, [table_info.table_id])
        return list(wrapper.snapshot_tag_info) if wrapper else []

    def get_tag(
        self,
        table_name: str,
        tag: str,
        namespace: str = "default",
    ) -> SnapshotTagInfo | None:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(
            DaoType.SelectTagByTableIdAndTag, [table_info.table_id, tag]
        )
        if wrapper and wrapper.snapshot_tag_info:
            return wrapper.snapshot_tag_info[0]
        return None

    def drop_tag(
        self,
        table_name: str,
        tag: str,
        namespace: str = "default",
    ) -> bool:
        table_info = self.get_table_info_by_name(table_name, namespace)
        wrapper = self._query(
            DaoType.DropTagByTableIdAndTag, [table_info.table_id, tag]
        )
        return bool(wrapper and wrapper.snapshot_tag_info)

    def get_all_partition_info_as_of(
        self,
        table_id: str,
        as_of_ms: int,
    ) -> Sequence[PartitionInfo]:
        """Latest version of every partition at or before ``as_of_ms``."""
        wrapper = self._query(
            DaoType.ListPartitionByTableIdAndTimestamp,
            [table_id, str(int(as_of_ms))],
        )
        if wrapper:
            return wrapper.partition_info
        return []

    def get_table_single_partition_data_info(
        self,
        partition_info: PartitionInfo,
    ) -> Sequence[DataCommitInfo]:
        return self.list_data_commit_info(
            partition_info.table_id,
            partition_info.partition_desc,
            partition_info.snapshot,
        )

    def get_data_files_of_single_partition(
        self,
        partition_info: PartitionInfo,
    ) -> list[str]:
        snapshot = [
            (commit_id.high, commit_id.low) for commit_id in partition_info.snapshot
        ]
        return self._inner.get_data_files_of_single_partition(
            partition_info.table_id,
            partition_info.partition_desc,
            snapshot,
        )

    def get_data_file_infos_of_single_partition(
        self,
        partition_info: PartitionInfo,
    ) -> list[tuple[str, tuple[str, ...]]]:
        """Active files together with their physical top-level columns.

        Columns come from the authoritative data-commit metadata. A file whose
        metadata predates column recording has an empty tuple and is treated as
        unknown by readers, never as "contains no columns".
        """
        snapshot = [
            (commit_id.high, commit_id.low) for commit_id in partition_info.snapshot
        ]
        infos = self._inner.get_data_file_infos_of_single_partition(
            partition_info.table_id,
            partition_info.partition_desc,
            snapshot,
        )
        return [(path, tuple(columns)) for path, columns in infos]

    def get_arrow_schema_by_table_name(
        self,
        table_name: str,
        namespace: str = "default",
        retain_partition_columns: bool = True,
    ) -> pyarrow.Schema:
        table_info = self.get_table_info_by_name(table_name, namespace)
        schema = table_info.table_schema
        exclude_partitions = None
        if not retain_partition_columns and len(table_info.partitions) > 0:
            exclude_partitions = frozenset(
                table_info.partitions.split(";")[0].split(",")
            )

        return _schema_from_metadata_str(schema, exclude_partitions)

    def get_schemas_by_table_name(
        self,
        table_name: str,
        namespace: str = "default",
        retain_partition_columns: bool = True,
    ) -> tuple[pyarrow.Schema, pyarrow.Schema | None]:
        table_info = self.get_table_info_by_name(table_name, namespace)
        schema = table_info.table_schema
        exclude_partitions = None
        if not retain_partition_columns and len(table_info.partitions) > 0:
            exclude_partitions = frozenset(
                table_info.partitions.split(";")[0].split(",")
            )

        return _schema_from_metadata_str(schema, exclude_partitions), None

    @staticmethod
    def get_partition_and_pk_cols(table_info: TableInfo) -> tuple[list[str], list[str]]:
        if not table_info.partitions:
            return [], []
        parts = table_info.partitions.split(";")
        part_cols = parts[0].split(",") if parts[0] else []
        pk_cols = parts[1].split(",") if parts[1] else []
        return part_cols, pk_cols

    @staticmethod
    def should_filter_partitions_by_all(
        partition_keys: Iterable[str], part_cols: list[str]
    ) -> bool:
        if not partition_keys:
            return False
        if collections.Counter(partition_keys) == collections.Counter(part_cols):
            return False
        if set(partition_keys).issubset(set(part_cols)):
            return True
        raise ValueError(
            f"Invalid partition name(s): {list(set(partition_keys) - set(part_cols))}"
        )

    def filter_partitions_from_all(
        self,
        partitions: dict[str, str],
        table_info: TableInfo,
    ) -> list[PartitionInfo]:
        partition_list = self.get_all_partition_info(table_info.table_id)
        if not partition_list:
            raise ValueError(f"Table `{table_info.table_name}` is empty")
        part_filter = []
        for part_key, part_value in partitions.items():
            part_filter.append("{}={}".format(part_key, part_value))
        partitions_infos = []
        for partition in partition_list:
            partition_desc = partition.partition_desc
            filtered = False
            for part in part_filter:
                if part not in partition_desc:
                    filtered = True
                    break
            if filtered:
                continue
            partitions_infos.append(partition)
        return partitions_infos

    def get_scan_plan_partitions(
        self,
        table_name: str,
        partitions: dict[str, str] | None = None,
        namespace: str = "default",
        as_of_ms: int | None = None,
        snapshot_commits: Mapping[str, Sequence[Uuid]] | None = None,
    ) -> list[LakeSoulScanPlanPartition]:
        partitions = partitions or {}
        table_info = self.get_table_info_by_name(table_name, namespace)

        part_cols, pk_cols = self.get_partition_and_pk_cols(table_info)
        if snapshot_commits is not None:
            part_filter = [f"{key}={value}" for key, value in partitions.items()]
            partition_infos = [
                PartitionInfo(
                    table_id=table_info.table_id,
                    partition_desc=desc,
                    version=0,
                    snapshot=list(commits),
                )
                for desc, commits in snapshot_commits.items()
                if all(item in desc for item in part_filter)
            ]
        elif as_of_ms is not None:
            partition_infos = self.get_all_partition_info_as_of(
                table_info.table_id, as_of_ms
            )
            part_filter = [
                "{}={}".format(key, value) for key, value in partitions.items()
            ]
            partition_infos = [
                partition
                for partition in partition_infos
                if all(item in partition.partition_desc for item in part_filter)
            ]
        elif self.should_filter_partitions_by_all(partitions.keys(), part_cols):
            partition_infos = self.filter_partitions_from_all(partitions, table_info)
        elif partitions and len(partitions) == len(part_cols):
            part_desc = []
            for part_col in part_cols:
                part_desc.append(f"{part_col}={partitions[part_col]}")
            part_desc = ",".join(part_desc)
            partition_infos = self.get_partition_info_by_table_id_and_desc(
                table_info.table_id, part_desc
            )
        else:
            partition_infos = self.get_all_partition_info(table_info.table_id)

        include_file_columns = _table_declares_text_index(table_info.properties)

        def _files_with_columns(
            partition: PartitionInfo,
        ) -> Sequence[tuple[str, tuple[str, ...]]]:
            if include_file_columns:
                return self.get_data_file_infos_of_single_partition(partition)
            return [
                (path, ())
                for path in self.get_data_files_of_single_partition(partition)
            ]

        plan_partitions = []
        if not partition_infos:
            pass
            # raise ValueError(
            #     f"Requested partition(s) {partitions} of table {table_name} does not exist or table is empty"
            # )
        if not pk_cols:
            for partition in partition_infos:
                file_infos = _files_with_columns(partition)
                plan_partitions.append(
                    LakeSoulScanPlanPartition(
                        [path for path, _ in file_infos],
                        [],
                        partition_info=_partition_desc_to_info(
                            partition.partition_desc
                        ),
                        file_exist_cols={
                            path: columns for path, columns in file_infos if columns
                        },
                    )
                )
        else:
            # group files by each bucket id and partition
            bucket_id_pattern = r".*_(\d+)(?:\..*)?$"
            for partition in partition_infos:
                files = collections.defaultdict(list)
                file_exist_cols: dict[str, tuple[str, ...]] = {}
                for path, columns in _files_with_columns(partition):
                    match = re.search(bucket_id_pattern, path)
                    if not match:
                        raise ValueError(
                            f"Cannot determine bucket id from file name {path}"
                        )
                    files[int(match.group(1))].append(path)
                    if columns:
                        file_exist_cols[path] = columns
                for bucket_id, bucket_files in files.items():
                    plan_partitions.append(
                        LakeSoulScanPlanPartition(
                            bucket_files,
                            pk_cols,
                            bucket_id,
                            partition_info=_partition_desc_to_info(
                                partition.partition_desc
                            ),
                            file_exist_cols={
                                path: file_exist_cols[path]
                                for path in bucket_files
                                if path in file_exist_cols
                            },
                        )
                    )
        return plan_partitions

    def get_data_files_and_pks_by_table_name(
        self,
        table_name: str,
        partitions: dict[str, str] | None = None,
        namespace: str = "default",
    ) -> tuple[list[str], list[str]]:
        part_filter = []
        partitions = partitions or {}
        for part_key, part_value in partitions.items():
            part_filter.append("{}={}".format(part_key, part_value))
        table_info = self.get_table_info_by_name(table_name, namespace)
        partition_list = self.get_all_partition_info(table_info.table_id)
        data_files = []
        for partition in partition_list:
            partition_desc = partition.partition_desc
            filtered = False
            for part in part_filter:
                if part not in partition_desc:
                    filtered = True
                    break
            if filtered:
                continue
            data_files.extend(self.get_data_files_of_single_partition(partition))
        _, pk_cols = self.get_partition_and_pk_cols(table_info)
        return data_files, pk_cols
