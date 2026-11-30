# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""LakeSoul-specific behavior for the dbt-postgres adapter.

The LakeSoul endpoint speaks the PostgreSQL wire protocol, but its SQL surface
is deliberately smaller than PostgreSQL.  This adapter keeps that boundary
visible: it generates explicit ``CREATE TABLE`` + ``INSERT`` statements
instead of ``CREATE TABLE AS`` and uses ``INSERT ... ON CONFLICT DO UPDATE``
instead of ``MERGE``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, ClassVar

import agate
from dbt.adapters.base import ConstraintSupport, available
from dbt.adapters.base.column import Column
from dbt.adapters.postgres.column import PostgresColumn
from dbt.adapters.postgres.impl import PostgresAdapter
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.lakesoul.connections import LakesoulConnectionManager
from dbt.adapters.lakesoul.relation import LakesoulRelation

# Built-in PostgreSQL type OIDs reported through RowDescription.  These are the
# types the adapter can create with the current LakeSoul PG DDL surface.
_SIMPLE_TYPE_OIDS: dict[int, str] = {
    16: "boolean",
    17: "bytea",
    18: "text",  # "char"
    19: "text",  # "name"
    20: "bigint",
    21: "smallint",
    23: "integer",
    25: "text",
    26: "bigint",  # oid
    114: "json",
    700: "real",
    701: "double precision",
    790: "money",
    1042: "character varying",
    1043: "character varying",
    1082: "date",
    1083: "time",
    1114: "timestamp",
    1184: "timestamp with time zone",
    1700: "numeric",
    2950: "uuid",
    3802: "jsonb",
}

# Array type OIDs and their element OIDs.
_ARRAY_TYPE_OIDS: dict[int, int] = {
    199: 114,  # json[]
    1000: 16,  # boolean[]
    1001: 17,  # bytea[]
    1005: 21,  # smallint[]
    1007: 23,  # integer[]
    1009: 25,  # text[]
    1014: 1042,  # char[]
    1015: 1043,  # varchar[]
    1016: 20,  # bigint[]
    1021: 700,  # real[]
    1022: 701,  # double precision[]
    1028: 26,  # oid[]
    1115: 1114,  # timestamp[]
    1182: 1082,  # date[]
    1185: 1184,  # timestamptz[]
    1231: 1700,  # numeric[]
    2951: 2950,  # uuid[]
    3807: 3802,  # jsonb[]
}

# Typmod-less numeric cannot be created by the LakeSoul DDL surface.  This
# fallback keeps the value representable (LakeSoul supports numeric up to 76
# digits) while making the loss of declared precision explicit in the README.
_FALLBACK_NUMERIC = (76, 38)

_KNOWN_TYPE_NAMES: dict[str, str] = {
    "bool": "boolean",
    "boolean": "boolean",
    "bytea": "bytea",
    "char": "text",
    "name": "text",
    "int2": "smallint",
    "smallint": "smallint",
    "int4": "integer",
    "integer": "integer",
    "int8": "bigint",
    "bigint": "bigint",
    "oid": "bigint",
    "text": "text",
    "varchar": "character varying",
    "bpchar": "character varying",
    "float4": "real",
    "real": "real",
    "float8": "double precision",
    "double precision": "double precision",
    "numeric": "numeric",
    "decimal": "numeric",
    "money": "money",
    "date": "date",
    "time": "time",
    "timestamp": "timestamp",
    "timestamptz": "timestamp with time zone",
    "json": "json",
    "jsonb": "jsonb",
    "uuid": "uuid",
}

_UNSUPPORTED_TYPE_NAMES = {
    "interval",
    "inet",
    "cidr",
    "macaddr",
    "macaddr8",
    "timetz",
    "time with time zone",
    "xml",
    "bit",
    "varbit",
    "tsvector",
    "tsquery",
}

_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


class LakesoulAdapter(PostgresAdapter):
    Relation = LakesoulRelation
    ConnectionManager = LakesoulConnectionManager
    Column = PostgresColumn

    CONSTRAINT_SUPPORT: ClassVar[dict] = {
        ConstraintType.check: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.not_null: ConstraintSupport.ENFORCED,
        ConstraintType.unique: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.primary_key: ConstraintSupport.ENFORCED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_SUPPORTED,
    }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._type_name_cache: dict[int, tuple[str, int]] = {}
        if self.config.credentials.database:
            LakesoulRelation.target_database = self.config.credentials.database

    # ------------------------------------------------------------------
    # dbt/postgres overrides
    # ------------------------------------------------------------------
    def _link_cached_relations(self, manifest) -> None:
        # dbt-postgres discovers view dependencies through pg_depend.  LakeSoul
        # has no user views, and the endpoint does not model pg_depend, so ask
        # for no links instead of running an unsupported catalog query.
        return None

    def _link_cached_database_relations(self, schemas) -> None:
        return None

    @available.parse_none
    def get_relation(self, database: str, schema: str, identifier: str):
        if database is not None:
            self.verify_database(database)
        return super().get_relation(database, schema, identifier)

    def valid_incremental_strategies(self):
        return ["append", "merge", "delete+insert"]

    @classmethod
    def convert_text_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "text"

    @classmethod
    def convert_number_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        return "double precision" if decimals else "bigint"

    @classmethod
    def convert_integer_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "bigint"

    @classmethod
    def convert_boolean_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "boolean"

    @classmethod
    def convert_datetime_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "timestamp"

    @classmethod
    def convert_date_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "date"

    @classmethod
    def convert_time_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "time"

    # ------------------------------------------------------------------
    # Jinja-callable helpers
    # ------------------------------------------------------------------
    @available
    def get_query_columns(self, sql: str) -> list[dict[str, Any]]:
        """Return inferred columns for a model query.

        The result is a list of ``{"name", "data_type"}`` dicts, because dbt's
        Jinja layer does not preserve adapter Column objects across calls.
        """
        columns = self._probe_columns(sql)
        result: list[dict[str, Any]] = []
        seen = set()
        for column in columns:
            name = column.name
            if name in seen:
                raise DbtRuntimeError(
                    "LakeSoul dbt adapter cannot create a table with duplicate "
                    f"column name {name!r}; add distinct aliases to the model."
                )
            seen.add(name)
            if not _IDENTIFIER_RE.match(name):
                raise DbtRuntimeError(
                    "LakeSoul dbt adapter only supports lowercase, unquoted "
                    f"column names; got {name!r}. Add a lowercase alias to the "
                    "model."
                )
            result.append({"name": name, "data_type": column.data_type})
        if not result:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter could not infer any columns from the model query."
            )
        return result

    @available
    def normalize_unique_key(self, unique_key: Any) -> list[str]:
        """Normalize dbt's unique_key config to simple lowercase columns."""
        if unique_key is None:
            return []
        if isinstance(unique_key, str):
            items: Sequence[Any] = [unique_key]
        elif isinstance(unique_key, (list, tuple)):
            items = unique_key
        else:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter requires unique_key to be a column name "
                f"or a list of column names; got {unique_key!r}."
            )

        result: list[str] = []
        for item in items:
            if not isinstance(item, str):
                raise DbtRuntimeError(
                    "LakeSoul dbt adapter requires unique_key entries to be "
                    f"column names; got {item!r}."
                )
            name = item.strip()
            if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
                name = name[1:-1].replace('""', '"')
            if not _IDENTIFIER_RE.match(name):
                raise DbtRuntimeError(
                    "LakeSoul dbt adapter only supports simple lowercase "
                    "column names in unique_key; got "
                    f"{item!r}. Expressions, casts and multi-part names are "
                    "not supported."
                )
            if name in result:
                raise DbtRuntimeError(
                    f"LakeSoul dbt adapter received duplicate unique_key "
                    f"column {name!r}."
                )
            result.append(name)
        return result

    @available
    def strip_trailing_semicolon(self, sql: str) -> str:
        """Remove trailing whitespace and semicolons from a model query."""
        return sql.rstrip().rstrip(";").rstrip()

    @available
    def commit_if_open(self) -> str:
        """Commit the current transaction when dbt has one open."""
        connection = self.connections.get_thread_connection()
        if connection.transaction_open:
            self.connections.commit()
        return ""

    # ------------------------------------------------------------------
    # Type inference
    # ------------------------------------------------------------------
    @available.parse(lambda *a, **k: [])
    def get_column_schema_from_query(self, sql: str) -> list[Column]:
        """Return Column objects with PostgreSQL typmod information."""
        return self._probe_columns(sql)

    def _probe_columns(self, sql: str) -> list[Column]:
        probe_sql = (
            "select * from (\n"
            f"{self.strip_trailing_semicolon(sql)}\n"
            ") as __dbt_lakesoul_probe limit 0"
        )
        _, cursor = self.connections.add_query(probe_sql, auto_begin=False)
        try:
            description = list(cursor.description or [])
            return [self._column_from_description(item) for item in description]
        finally:
            cursor.close()

    def _column_from_description(self, description: Any) -> Column:
        name = description.name
        oid = int(description.type_code)
        dtype, char_size, numeric_precision, numeric_scale = self._type_from_oid(oid)

        if oid in (1042, 1043):
            internal_size = getattr(description, "internal_size", None)
            if internal_size is not None and internal_size > 0:
                char_size = int(internal_size)
                dtype = "character varying"
        elif oid == 1700:
            precision = getattr(description, "precision", None)
            scale = getattr(description, "scale", None)
            if precision is not None and scale is not None:
                precision = int(precision)
                scale = int(scale)
            if (
                precision is None
                or scale is None
                or (precision == 65535 and scale == 65535)
            ):
                numeric_precision, numeric_scale = _FALLBACK_NUMERIC
            elif precision < 1 or precision > 76 or scale < 0 or scale > precision:
                raise DbtRuntimeError(
                    "LakeSoul dbt adapter cannot create a numeric column with "
                    f"precision {precision} and scale {scale}; LakeSoul supports "
                    "numeric precision up to 76 and a scale no larger than the "
                    "precision. Cast the expression to a supported numeric type."
                )
            else:
                numeric_precision = precision
                numeric_scale = scale
            dtype = "numeric"

        return PostgresColumn(
            name,
            dtype,
            char_size,
            numeric_precision,
            numeric_scale,
        )

    def _type_from_oid(
        self, oid: int
    ) -> tuple[str, int | None, int | None, int | None]:
        if oid in _SIMPLE_TYPE_OIDS:
            dtype = _SIMPLE_TYPE_OIDS[oid]
            if dtype == "numeric":
                return dtype, None, _FALLBACK_NUMERIC[0], _FALLBACK_NUMERIC[1]
            return dtype, None, None, None

        if oid in _ARRAY_TYPE_OIDS:
            return self._array_type_for(_ARRAY_TYPE_OIDS[oid])

        type_name, element_oid = self._lookup_pg_type(oid)
        if element_oid:
            return self._array_type_for(element_oid)

        normalized = type_name.strip().lower()
        is_array_name = normalized.startswith("_")
        normalized = normalized.removeprefix("_")
        if normalized in _UNSUPPORTED_TYPE_NAMES:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter cannot create a column of PostgreSQL type "
                f"{type_name!r} (OID {oid}); it is not supported by LakeSoul "
                "table storage."
            )
        if normalized in _KNOWN_TYPE_NAMES:
            dtype = _KNOWN_TYPE_NAMES[normalized]
            if is_array_name:
                if dtype == "numeric":
                    dtype = f"numeric({_FALLBACK_NUMERIC[0]},{_FALLBACK_NUMERIC[1]})"
                return f"{dtype}[]", None, None, None
            if dtype == "numeric":
                return dtype, None, _FALLBACK_NUMERIC[0], _FALLBACK_NUMERIC[1]
            return dtype, None, None, None
        if normalized in {"vector", "halfvec", "sparsevec"}:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter does not infer pgvector column types yet; "
                f"the model produces PostgreSQL type {type_name!r}. Cast the "
                "column to text in the model or create the vector column "
                "separately."
            )
        raise DbtRuntimeError(
            "LakeSoul dbt adapter cannot infer a LakeSoul column type for "
            f"PostgreSQL type {type_name!r} (OID {oid}). Cast the expression to "
            "a supported type in the model."
        )

    def _array_type_for(
        self, element_oid: int
    ) -> tuple[str, int | None, int | None, int | None]:
        element = self._type_from_oid(element_oid)
        element_type = element[0]
        if element_type == "numeric":
            # An array element has no typmod of its own.  Keep the same
            # documented fallback as a bare numeric column.
            element_type = f"numeric({_FALLBACK_NUMERIC[0]},{_FALLBACK_NUMERIC[1]})"
        return f"{element_type}[]", None, None, None

    def _lookup_pg_type(self, oid: int) -> tuple[str, int]:
        if oid in self._type_name_cache:
            return self._type_name_cache[oid]
        sql = f"select typname, typelem from pg_catalog.pg_type where oid = {int(oid)}"
        _, cursor = self.connections.add_query(sql, auto_begin=False)
        try:
            row = cursor.fetchone()
        finally:
            cursor.close()
        if row is None:
            raise DbtRuntimeError(
                "LakeSoul dbt adapter could not resolve PostgreSQL type OID "
                f"{oid}; cast the expression to a supported type in the model."
            )
        type_name = str(row[0])
        element_oid = int(row[1] or 0)
        self._type_name_cache[oid] = (type_name, element_oid)
        return type_name, element_oid
