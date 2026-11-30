# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from dataclasses import dataclass

import pytest
from dbt.adapters.postgres.column import PostgresColumn
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.lakesoul.impl import LakesoulAdapter


@dataclass
class Description:
    name: str
    type_code: int
    internal_size: int = 0
    precision: int | None = None
    scale: int | None = None


def _adapter() -> LakesoulAdapter:
    adapter = object.__new__(LakesoulAdapter)
    adapter._type_name_cache = {}
    return adapter


def _column(oid: int, **kwargs):
    return _adapter()._column_from_description(
        Description(name="value", type_code=oid, **kwargs)
    )


def test_common_scalar_types():
    assert _column(20).data_type == "bigint"
    assert _column(23).data_type == "integer"
    assert _column(25).data_type == "text"
    assert _column(16).data_type == "boolean"
    assert _column(1082).data_type == "date"
    assert _column(1114).data_type == "timestamp"
    assert _column(1184).data_type == "timestamp with time zone"
    assert _column(2950).data_type == "uuid"
    assert _column(3802).data_type == "jsonb"


def test_varchar_length_is_taken_from_psycopg2_internal_size():
    assert _column(1043, internal_size=12).data_type == "character varying(12)"
    assert _column(1042, internal_size=5).data_type == "character varying(5)"


def test_numeric_precision_and_scale_are_preserved():
    assert _column(1700, precision=10, scale=3).data_type == "numeric(10,3)"


def test_unbounded_numeric_uses_documented_fallback():
    column = _column(1700, precision=65535, scale=65535)
    assert isinstance(column, PostgresColumn)
    assert column.data_type == "numeric(76,38)"


def test_numeric_above_lakesoul_limit_is_rejected():
    with pytest.raises(DbtRuntimeError, match="precision 100"):
        _column(1700, precision=100, scale=2)


def test_known_array_types():
    assert _column(1007).data_type == "integer[]"
    assert _column(1009).data_type == "text[]"
    assert _column(1016).data_type == "bigint[]"
    assert _column(1231).data_type == "numeric(76,38)[]"


def test_unknown_type_uses_pg_type_lookup(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(
        adapter,
        "_lookup_pg_type",
        lambda oid: ("_int4", 23),
    )
    column = adapter._column_from_description(
        Description(name="value", type_code=99999)
    )
    assert column.data_type == "integer[]"


def test_array_name_without_element_oid(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(adapter, "_lookup_pg_type", lambda oid: ("_int4", 0))
    column = adapter._column_from_description(
        Description(name="value", type_code=99999)
    )
    assert column.data_type == "integer[]"


def test_unsupported_type_is_rejected(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(adapter, "_lookup_pg_type", lambda oid: ("interval", 0))
    with pytest.raises(DbtRuntimeError, match="not supported by LakeSoul"):
        adapter._column_from_description(Description(name="value", type_code=1186))


def test_vector_type_is_rejected(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(adapter, "_lookup_pg_type", lambda oid: ("vector", 0))
    with pytest.raises(DbtRuntimeError, match="pgvector"):
        adapter._column_from_description(Description(name="value", type_code=99999))


def test_unknown_type_is_rejected(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(adapter, "_lookup_pg_type", lambda oid: ("custom_type", 0))
    with pytest.raises(DbtRuntimeError, match="cannot infer"):
        adapter._column_from_description(Description(name="value", type_code=99999))


def test_query_columns_reject_duplicates(monkeypatch):
    adapter = _adapter()
    columns = [
        PostgresColumn("value", "bigint"),
        PostgresColumn("value", "text"),
    ]
    monkeypatch.setattr(adapter, "_probe_columns", lambda sql: columns)
    with pytest.raises(DbtRuntimeError, match="duplicate column"):
        adapter.get_query_columns("select 1")


def test_query_columns_reject_uppercase_names(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(
        adapter, "_probe_columns", lambda sql: [PostgresColumn("Value", "text")]
    )
    with pytest.raises(DbtRuntimeError, match="lowercase"):
        adapter.get_query_columns("select 1")


def test_query_columns_return_jinja_friendly_dicts(monkeypatch):
    adapter = _adapter()
    monkeypatch.setattr(
        adapter,
        "_probe_columns",
        lambda sql: [PostgresColumn("value", "character varying", 12)],
    )
    assert adapter.get_query_columns("select 1") == [
        {"name": "value", "data_type": "character varying(12)"}
    ]


def test_normalize_unique_key_variants():
    adapter = _adapter()
    assert adapter.normalize_unique_key(None) == []
    assert adapter.normalize_unique_key("id") == ["id"]
    assert adapter.normalize_unique_key('"id"') == ["id"]
    assert adapter.normalize_unique_key(["id", "day"]) == ["id", "day"]


@pytest.mark.parametrize(
    "value",
    [
        "coalesce(id, 0)",
        "public.id",
        "ID",
        ["id", "id"],
        [1],
        {"id": True},
    ],
)
def test_normalize_unique_key_rejects_complex_values(value):
    with pytest.raises(DbtRuntimeError):
        _adapter().normalize_unique_key(value)


def test_strip_trailing_semicolon():
    adapter = _adapter()
    assert adapter.strip_trailing_semicolon("select 1;\n") == "select 1"
    assert adapter.strip_trailing_semicolon("select 1") == "select 1"
