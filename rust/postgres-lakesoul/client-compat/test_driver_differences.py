# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Differences between what the drivers put on the wire, against PostgreSQL.

`raw` binds through libpq with explicit parameter OIDs and formats, because a
driver picks them itself: psycopg2 never sends a parameter at all, and psycopg3
always declares a type for a Decimal. The decimal cases state both servers'
results where they differ.
"""

from __future__ import annotations

import struct
from contextlib import closing
from decimal import Decimal

import psycopg
import pytest
from conftest import assert_sqlstate, connect
from psycopg import pq

UNSPECIFIED, TEXT, UNKNOWN, BPCHAR, VARCHAR, NUMERIC = 0, 25, 705, 1042, 1043, 1700
TEXT_ARRAY, BPCHAR_ARRAY, VARCHAR_ARRAY = 1009, 1014, 1015
TEXT_FORMAT, BINARY_FORMAT = pq.Format.TEXT, pq.Format.BINARY

PRECISE = Decimal("123456789012345678901234567890.1234567891")
NEIGHBOUR = Decimal("123456789012345678901234567890.1234567892")


def raw(connection, sql, value, oid, value_format=TEXT_FORMAT):
    """Run `sql` with one bound parameter; return (type OIDs, rows)."""
    result = connection.pgconn.exec_params(sql.encode(), [value], [oid], [value_format])
    if result.status not in (pq.ExecStatus.TUPLES_OK, pq.ExecStatus.COMMAND_OK):
        raise psycopg.errors.error_from_result(result)
    oids = [result.ftype(index) for index in range(result.nfields)]
    rows = [
        tuple(
            None if value is None else value.decode()
            for value in (result.get_value(row, i) for i in range(result.nfields))
        )
        for row in range(result.ntuples)
    ]
    return oids, rows


def parameter_type(connection, sql) -> int:
    """The type OID ParameterDescription reports for an undeclared `$1`."""
    result = connection.pgconn.prepare(b"", sql.encode())
    assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
    return connection.pgconn.describe_prepared(b"").param_type(0)


def binary_array(element_oid: int, *elements: str) -> bytes:
    encoded = [element.encode() for element in elements]
    return struct.pack("!iiIii", 1, 0, element_oid, len(encoded), 1) + b"".join(
        struct.pack("!i", len(element)) + element for element in encoded
    )


@pytest.fixture
def connection():
    with closing(connect("psycopg3")) as connection:
        yield connection


@pytest.fixture
def numeric_table(table_factory):
    table = table_factory("id bigint PRIMARY KEY, n numeric(60,10)", "client_exact")
    with closing(connect("psycopg3")) as connection:
        connection.execute(f"INSERT INTO {table} VALUES (%s, %s)", (1, PRECISE))
    return table


@pytest.mark.parametrize("oid", [UNSPECIFIED, NUMERIC])
def test_numeric_parameter_compares_exactly(connection, numeric_table, oid):
    equals = f"SELECT id FROM {numeric_table} WHERE n = $1"
    at_least = f"SELECT id FROM {numeric_table} WHERE n >= $1"
    assert parameter_type(connection, equals) == NUMERIC
    for sql in (equals, at_least):
        assert raw(connection, sql, str(PRECISE).encode(), oid)[1] == [("1",)]
        assert raw(connection, sql, str(NEIGHBOUR).encode(), oid)[1] == []


def test_psycopg3_decimal_compares_exactly(connection, numeric_table):
    sql = f"SELECT id FROM {numeric_table} WHERE n = %s"
    assert connection.execute(sql, (PRECISE,)).fetchall() == [(1,)]
    assert connection.execute(sql, (NEIGHBOUR,)).fetchall() == []


def test_precise_decimal_differences(connection, numeric_table):
    """Where a 40-digit value is lost, or reported with another type."""
    is_lakesoul = "LakeSoul" in connection.execute("SELECT version()").fetchone()[0]
    # Without any type, PostgreSQL resolves the result to text and LakeSoul
    # leaves it unknown. The text of the value is exact on both.
    oids, rows = raw(connection, "SELECT $1", str(PRECISE).encode(), UNSPECIFIED)
    assert oids == [UNKNOWN if is_lakesoul else TEXT]
    assert rows == [(str(PRECISE),)]

    # psycopg2 writes the value into the SQL text, where LakeSoul reads a
    # decimal literal as float8.
    with closing(connect("psycopg2")) as literals, literals.cursor() as cursor:
        sql = f"SELECT id FROM {numeric_table} WHERE n = %s"
        assert str(PRECISE) in cursor.mogrify(sql, (PRECISE,)).decode()
        cursor.execute(sql, (PRECISE,))
        assert cursor.fetchall() == ([] if is_lakesoul else [(1,)])

    # LakeSoul binds an unconstrained numeric with at most 28 digits.
    sql = f"SELECT id FROM {numeric_table} WHERE n = $1::numeric"
    for oid in (UNSPECIFIED, NUMERIC):
        if is_lakesoul:
            with pytest.raises(psycopg.Error) as refused:
                raw(connection, sql, str(PRECISE).encode(), oid)
            assert_sqlstate("22P02", refused.value)
        else:
            assert raw(connection, sql, str(PRECISE).encode(), oid)[1] == [("1",)]


@pytest.fixture
def length_table(table_factory):
    return table_factory(
        "id bigint PRIMARY KEY, v varchar(4), c char(4), va varchar(4)[], ca char(4)[]",
        "client_bound_length",
    )


def text_array(*elements: str) -> bytes:
    return ("{" + ",".join(elements) + "}").encode()


SCALAR_CASES = [
    (column, oid, value_format)
    for column, own_oid in (("v", VARCHAR), ("c", BPCHAR))
    for oid in (UNSPECIFIED, TEXT, own_oid)
    for value_format in (TEXT_FORMAT, BINARY_FORMAT)
]
ARRAY_CASES = [
    (column, oid, value_format)
    for column, own_oid in (("va", VARCHAR_ARRAY), ("ca", BPCHAR_ARRAY))
    for oid in (UNSPECIFIED, TEXT_ARRAY, own_oid)
    for value_format in (TEXT_FORMAT, BINARY_FORMAT)
]


@pytest.mark.parametrize("column, oid, value_format", SCALAR_CASES)
def test_bound_character_length(connection, length_table, column, oid, value_format):
    sql = f"INSERT INTO {length_table} (id, {column}) VALUES (1, $1)"
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, sql, b"abcde", oid, value_format)
    assert_sqlstate("22001", refused.value)
    raw(connection, sql, "\u00e9\u00e9\u00e9\u00e9".encode(), oid, value_format)
    rows = connection.execute(f"SELECT {column} FROM {length_table}").fetchall()
    assert rows == [("\u00e9" * 4,)]


@pytest.mark.parametrize("column, oid, value_format", ARRAY_CASES)
def test_bound_array_element_length(
    connection, length_table, column, oid, value_format
):
    element_oid = {"va": VARCHAR, "ca": BPCHAR}[column]
    if oid == TEXT_ARRAY:
        element_oid = TEXT

    def encode(*elements):
        if value_format == BINARY_FORMAT:
            return binary_array(element_oid, *elements)
        return text_array(*elements)

    sql = f"INSERT INTO {length_table} (id, {column}) VALUES (1, $1)"
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, sql, encode("abcd", "abcde"), oid, value_format)
    assert_sqlstate("22001", refused.value)
    raw(connection, sql, encode("abcd", "wxyz"), oid, value_format)
    rows = connection.execute(f"SELECT {column} FROM {length_table}").fetchall()
    assert rows == [(["abcd", "wxyz"],)]


@pytest.mark.parametrize("placeholder", ["%s", "%b"])
def test_driver_bound_length(connection, length_table, placeholder):
    for column, value in (("v", "abcde"), ("va", ["ok", "abcde"])):
        with pytest.raises(psycopg.Error) as refused:
            connection.execute(
                f"INSERT INTO {length_table} (id, {column}) VALUES (1, {placeholder})",
                (value,),
            )
        assert_sqlstate("22001", refused.value)


@pytest.mark.parametrize("cast", ["", "::text[]", "::varchar[]"])
@pytest.mark.parametrize("placeholder", ["%s", "%b"])
def test_driver_bound_array_with_a_cast(connection, length_table, placeholder, cast):
    """SQLAlchemy writes an unlimited cast around every array parameter."""
    sql = f"INSERT INTO {length_table} (id, va) VALUES (1, {placeholder}{cast})"
    for refused_value in (["12345"], ["ok", None, "\u00e9" * 5]):
        with pytest.raises(psycopg.Error) as refused:
            connection.execute(sql, (refused_value,))
        assert_sqlstate("22001", refused.value)
    stored = ["1234", None, "\u00e9" * 4]
    connection.execute(sql, (stored,))
    rows = connection.execute(f"SELECT va FROM {length_table}").fetchall()
    assert rows == [(stored,)]


@pytest.mark.parametrize("kind", ["varchar", "char"])
@pytest.mark.parametrize(
    "width, value, expected", [(2, "é中c", "é中"), (4, "é中cde", "é中cd")]
)
def test_bound_limited_character_cast(
    connection, length_table, kind, width, value, expected
):
    sql = f"INSERT INTO {length_table} (id, v) VALUES (1, $1::{kind}({width})) RETURNING v"
    assert raw(connection, sql, value.encode(), UNSPECIFIED)[1] == [(expected,)]
    assert connection.execute(f"SELECT v FROM {length_table}").fetchall() == [
        (expected,)
    ]


@pytest.mark.parametrize("kind", ["varchar", "char"])
def test_bound_array_cast_truncates_each_element(connection, length_table, kind):
    sql = f"INSERT INTO {length_table} (id, va) VALUES (1, $1::{kind}(2)[])"
    raw(connection, sql, text_array("abcde", "NULL", "é中x"), TEXT_ARRAY)
    select = f"SELECT va FROM {length_table}"
    assert connection.execute(select).fetchall() == [(["ab", None, "é中"],)]
    update = (
        f"INSERT INTO {length_table} (id) VALUES (1) "
        f"ON CONFLICT (id) DO UPDATE SET va = $1::{kind}(2)[]"
    )
    raw(connection, update, text_array("xyz"), TEXT_ARRAY)
    assert connection.execute(select).fetchall() == [(["xy"],)]


@pytest.mark.parametrize("width", [3, 6])
def test_bound_character_cast_padding(connection, length_table, width):
    sql = (
        f"INSERT INTO {length_table} (id, v, c) "
        f"VALUES (1, $1::char({width}), $1::char({width}))"
    )
    raw(connection, sql, b"a ", TEXT)
    rows = connection.execute(f"SELECT v, c FROM {length_table}").fetchall()
    assert rows == [("a", "a   ")]
    update = (
        f"INSERT INTO {length_table} (id) VALUES (1) "
        "ON CONFLICT (id) DO UPDATE SET c = $1::char(6)"
    )
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, update, b"abcde", TEXT)
    assert_sqlstate("22001", refused.value)


@pytest.mark.parametrize("kind", ["varchar", "char"])
def test_bound_cast_in_conflict_assignment(connection, length_table, kind):
    sql = (
        f"INSERT INTO {length_table} (id, v) VALUES (1, 'ok') "
        f"ON CONFLICT (id) DO UPDATE SET v = $1::{kind}(2)"
    )
    select = f"SELECT v FROM {length_table}"
    raw(connection, sql, b"abcde", TEXT, BINARY_FORMAT)
    raw(connection, sql + " WHERE false", b"abcde", TEXT, BINARY_FORMAT)
    assert connection.execute(select).fetchall() == [("ok",)]
    rows = raw(connection, sql + " RETURNING v", b"abcde", TEXT, BINARY_FORMAT)[1]
    assert rows == [("ab",)]
    assert connection.execute(select).fetchall() == rows


def test_cast_is_per_occurrence_and_precedes_assignment(connection, length_table):
    sql = f"INSERT INTO {length_table} (id, v) VALUES (1, $1::varchar(2)), (2, $1::varchar(5))"
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, sql, b"abcde", TEXT)
    assert_sqlstate("22001", refused.value)
    raw(connection, sql, b"abcd", TEXT)
    rows = connection.execute(f"SELECT v FROM {length_table} ORDER BY id").fetchall()
    assert rows == [("ab",), ("abcd",)]


@pytest.mark.parametrize("value_format", [TEXT_FORMAT, BINARY_FORMAT])
def test_bound_length_in_conflict_assignment(connection, length_table, value_format):
    sql = (
        f"INSERT INTO {length_table} (id, v) VALUES (1, 'ok') "
        "ON CONFLICT (id) DO UPDATE SET v = $1"
    )
    # PostgreSQL custom plans can fold the assignment cast at plan time.
    # Compare execution-time checks with a generic plan, as in LakeSoul.
    if "LakeSoul" not in connection.execute("SELECT version()").fetchone()[0]:
        connection.execute("SET plan_cache_mode = force_generic_plan")
    # The first execution inserts, and the second skips the update.
    raw(connection, sql, b"abcde", TEXT, value_format)
    raw(connection, sql + " WHERE false", b"abcde", TEXT, value_format)
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, sql, b"abcde", TEXT, value_format)
    assert_sqlstate("22001", refused.value)
    select = f"SELECT v FROM {length_table}"
    assert connection.execute(select).fetchall() == [("ok",)]
    raw(connection, sql, ("\u00e9" * 4).encode(), TEXT, value_format)
    assert connection.execute(select).fetchall() == [("\u00e9" * 4,)]


def test_bound_array_in_conflict_assignment(connection, length_table):
    connection.execute(f"INSERT INTO {length_table} (id) VALUES (1)")
    sql = (
        f"INSERT INTO {length_table} (id) VALUES (1) "
        "ON CONFLICT (id) DO UPDATE SET va = $1::text[]"
    )
    with pytest.raises(psycopg.Error) as refused:
        raw(connection, sql, text_array("ok", "abcde"), TEXT_ARRAY)
    assert_sqlstate("22001", refused.value)
    raw(connection, sql, text_array("ok", "abcd"), TEXT_ARRAY)
    rows = connection.execute(f"SELECT va FROM {length_table}").fetchall()
    assert rows == [(["ok", "abcd"],)]


def test_bound_length_in_every_row_and_in_upserts(connection, length_table):
    for sql in (
        f"INSERT INTO {length_table} (id, v) VALUES (1, 'ok'), (2, $1)",
        f"INSERT INTO {length_table} (id, v) VALUES (1, $1) "
        "ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        f"INSERT INTO {length_table} (id, v) VALUES (1, $1) RETURNING v",
    ):
        with pytest.raises(psycopg.Error) as refused:
            raw(connection, sql, b"abcde", UNSPECIFIED)
        assert_sqlstate("22001", refused.value)
    count = connection.execute(f"SELECT count(*) FROM {length_table}").fetchone()
    assert count == (0,)
