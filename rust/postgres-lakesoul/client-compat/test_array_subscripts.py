# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL array subscripts: element OIDs, values and index parameters."""

from __future__ import annotations

import uuid
from contextlib import closing

import pytest
from conftest import connect, description, one
from psycopg import pq

UNSPECIFIED, INT4, TEXT, FLOAT8, VARCHAR, UUID = 0, 23, 25, 701, 1043, 2950
JSON, JSONB = 114, 3802
ELEMENT = uuid.UUID("11111111-2222-3333-4444-555555555555")


@pytest.fixture
def connection():
    with closing(connect("psycopg3")) as connection:
        yield connection


@pytest.fixture
def array_table(table_factory):
    table = table_factory(
        "id bigint PRIMARY KEY, i integer[], t text[], u uuid[], v varchar(4)[], "
        "f float8[]",
        "client_subscript",
    )
    with closing(connect("psycopg3")) as connection:
        connection.execute(
            f"INSERT INTO {table} VALUES (1, ARRAY[7, 8], ARRAY['a', 'b'], "
            f"ARRAY['{ELEMENT}']::uuid[], ARRAY['wxyz'], ARRAY[1.5, 2.5]::float8[])"
        )
    return table


def test_subscript_types_and_values(driver, connector, array_table):
    with closing(connector(driver)) as connection:
        if driver == "psycopg2":
            import psycopg2.extras

            psycopg2.extras.register_uuid(conn_or_curs=connection)
        with connection.cursor() as cursor:
            row = one(
                cursor,
                f"SELECT i[2] AS i, t[1] AS t, u[1] AS u, v[1] AS v, f[2] AS f "
                f"FROM {array_table}",
            )
            assert row == (8, "a", ELEMENT, "wxyz", 2.5)
            assert description(cursor) == [
                ("i", INT4),
                ("t", TEXT),
                ("u", UUID),
                ("v", VARCHAR),
                ("f", FLOAT8),
            ]


def test_subscript_in_binary_results(connection, array_table):
    with connection.cursor(binary=True) as cursor:
        cursor.execute(f"SELECT i[1], u[1], v[1] FROM {array_table}")
        assert cursor.fetchone() == (7, ELEMENT, "wxyz")


@pytest.mark.parametrize("index", ["0", "-1", "3", "NULL::int", "id - 2"])
def test_subscript_outside_the_array(connection, array_table, index):
    row = connection.execute(f"SELECT i[{index}], t[{index}] FROM {array_table}")
    assert row.fetchone() == (None, None)


@pytest.mark.parametrize("oid", [UNSPECIFIED, INT4])
def test_subscript_parameter(connection, array_table, oid):
    sql = f"SELECT i[$1] FROM {array_table}".encode()
    pg = connection.pgconn
    prepared = pg.prepare(b"", sql)
    assert prepared.status == pq.ExecStatus.COMMAND_OK, prepared.error_message
    assert pg.describe_prepared(b"").param_type(0) == INT4
    for index, expected in [(b"2", b"8"), (b"-1", None)]:
        result = pg.exec_params(sql, [index], [oid], [pq.Format.TEXT])
        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
        assert (result.ntuples, result.nfields, result.ftype(0)) == (1, 1, INT4)
        assert result.get_value(0, 0) == expected


def test_subscript_in_predicates(connection, array_table):
    sql = f"SELECT id FROM {array_table} WHERE u[1] = %s AND t[2] = %s"
    assert connection.execute(sql, (ELEMENT, "b")).fetchall() == [(1,)]


@pytest.fixture
def item_table(table_factory):
    table = table_factory(
        "id bigint PRIMARY KEY, x integer, u uuid, v varchar(4), j json, b jsonb",
        "client_subscript_agg",
    )
    with closing(connect("psycopg3")) as connection:
        connection.execute(
            f"INSERT INTO {table} VALUES "
            f"(1, 30, '{ELEMENT}', 'wxyz', '{{\"a\": 1}}', '{{\"a\": 1}}'), "
            f"(2, 10, '{uuid.UUID(int=0)}', 'b', '{{}}', '{{}}'), "
            f"(3, 20, '{uuid.UUID(int=0)}', 'c', '{{}}', '{{}}')"
        )
    return table


# The literal is planned as an ordered aggregate, the expression as a subscript.
@pytest.mark.parametrize("index", ["3", "1 + 2"])
@pytest.mark.parametrize("binary", [False, True])
def test_aggregate_subscript_types_and_values(connection, item_table, index, binary):
    columns = ", ".join(
        f"(array_agg({name} ORDER BY id DESC))[{index}] AS {name}" for name in "xuvjb"
    )
    with connection.cursor(binary=binary) as cursor:
        cursor.execute(f"SELECT {columns} FROM {item_table}")
        assert cursor.fetchall() == [(30, ELEMENT, "wxyz", {"a": 1}, {"a": 1})]
        assert description(cursor) == [
            ("x", INT4),
            ("u", UUID),
            ("v", VARCHAR),
            ("j", JSON),
            ("b", JSONB),
        ]


@pytest.mark.parametrize("index", ["0", "-1", "4", "NULL", "NULL::int", "1 - 2"])
def test_aggregate_subscript_outside_the_array(connection, item_table, index):
    row = connection.execute(
        f"SELECT (array_agg(x ORDER BY x))[{index}] FROM {item_table}"
    )
    assert row.fetchall() == [(None,)]


@pytest.mark.parametrize("oid", [UNSPECIFIED, INT4])
def test_aggregate_subscript_parameter(connection, item_table, oid):
    sql = f"SELECT (array_agg(x ORDER BY x))[$1] FROM {item_table}".encode()
    pg = connection.pgconn
    prepared = pg.prepare(b"", sql)
    assert prepared.status == pq.ExecStatus.COMMAND_OK, prepared.error_message
    assert pg.describe_prepared(b"").param_type(0) == INT4
    for index, expected in [(b"2", b"20"), (b"0", None), (b"-1", None), (None, None)]:
        result = pg.exec_params(sql, [index], [oid], [pq.Format.TEXT])
        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
        assert (result.ntuples, result.nfields, result.ftype(0)) == (1, 1, INT4)
        assert result.get_value(0, 0) == expected


@pytest.mark.parametrize("binary", [False, True])
def test_json_array_subscript(connection, binary):
    with connection.cursor(binary=binary) as cursor:
        cursor.execute(
            "SELECT (ARRAY['{\"a\": 1}']::json[])[1] AS j, "
            "(ARRAY['{\"a\": 1}']::jsonb[])[1] AS b"
        )
        assert cursor.fetchall() == [({"a": 1}, {"a": 1})]
        assert description(cursor) == [("j", JSON), ("b", JSONB)]
