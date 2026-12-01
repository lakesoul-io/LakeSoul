# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Real ADBC PostgreSQL read/write baseline.

ADBC reads through `COPY (<query>) TO STDOUT (FORMAT binary)` by default and
writes through `COPY <table> (...) FROM STDIN (FORMAT binary)`. The test uses
the Python driver's DBAPI wrapper and pyarrow tables, then verifies the
resulting rows with psycopg2.
"""

from __future__ import annotations

import datetime
import decimal
import json
import os
import uuid

import adbc_driver_postgresql.dbapi
import pyarrow as pa
import psycopg2

DSN = os.environ["ADBC_PG_DSN"]
READ_TABLE = "adbc_read_types"
CREATE_TABLE = "adbc_created"
APPEND_TABLE = "adbc_append"
REPLACE_TABLE = "adbc_replace"
CREATE_APPEND_TABLE = "adbc_create_append"
ROLLBACK_TABLE = "adbc_rollback"
ARRAY_TABLE = "adbc_array_types"

TABLES = [
    READ_TABLE,
    CREATE_TABLE,
    APPEND_TABLE,
    REPLACE_TABLE,
    CREATE_APPEND_TABLE,
    ROLLBACK_TABLE,
    ARRAY_TABLE,
]
READ_DDL = f"""
CREATE TABLE {READ_TABLE} (
    id BIGINT PRIMARY KEY,
    flag BOOLEAN,
    n INTEGER,
    amount NUMERIC(18,4),
    name TEXT,
    day DATE,
    ts TIMESTAMPTZ,
    uid UUID,
    doc JSONB,
    tags TEXT[]
)
"""


def pg_connect():
    return psycopg2.connect(DSN)


def drop_tables() -> None:
    with pg_connect() as connection:
        with connection.cursor() as cursor:
            for table in TABLES:
                cursor.execute(f'DROP TABLE IF EXISTS "{table}"')


def scalar(sql: str):
    with pg_connect() as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchone()[0]


def rows(sql: str):
    with pg_connect() as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall()


def arrow_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "flag": pa.array([True, False], pa.bool_()),
            "n": pa.array([10, 20], pa.int32()),
            "value": pa.array([1.5, 2.5], pa.float64()),
            "name": pa.array(["one", "two"], pa.string()),
            "day": pa.array(
                [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)],
                pa.date32(),
            ),
            "ts": pa.array(
                [
                    datetime.datetime(
                        2026, 1, 1, 1, 2, 3, tzinfo=datetime.timezone.utc
                    ),
                    datetime.datetime(
                        2026, 1, 2, 4, 5, 6, tzinfo=datetime.timezone.utc
                    ),
                ],
                pa.timestamp("us", tz="UTC"),
            ),
        }
    )


def array_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "tags": pa.array([["x", None, "z"], []], pa.list_(pa.string())),
            "nums": pa.array([[1, 2, 3], None], pa.list_(pa.int64())),
            "amounts": pa.array(
                [[decimal.Decimal("1.25"), None], []],
                pa.list_(pa.decimal128(10, 2)),
            ),
            "uids": pa.ListArray.from_arrays(
                pa.array([0, 2, 2], pa.int32()),
                pa.array(
                    [
                        uuid.UUID("550e8400-e29b-41d4-a716-446655440000").bytes,
                        None,
                    ],
                    pa.uuid(),
                ),
            ),
            "docs": pa.ListArray.from_arrays(
                pa.array([0, 2, 2], pa.int32()),
                pa.array([json.dumps({"a": 1}), None], pa.json_()),
            ),
        }
    )


def find_table(objects, table_name):
    for catalog in objects:
        for schema in catalog["catalog_db_schemas"] or []:
            for table in schema["db_schema_tables"] or []:
                if table["table_name"] == table_name:
                    return table
    raise AssertionError(f"{table_name} missing from {objects}")


drop_tables()

with adbc_driver_postgresql.dbapi.connect(DSN) as connection:
    with connection.cursor() as cursor:
        # Read path: default ADBC uses binary COPY over the query.
        cursor.execute(READ_DDL)
        cursor.execute(
            f"""
            INSERT INTO {READ_TABLE}
                (id, flag, n, amount, name, day, ts, uid, doc, tags)
            VALUES
                (1, true, 10, 12.3400, 'one', DATE '2026-01-01',
                 TIMESTAMPTZ '2026-01-01 01:02:03+00',
                 '550e8400-e29b-41d4-a716-446655440000',
                 '{{"a":1}}', ARRAY['x','y']),
                (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
            """
        )
        connection.commit()

        cursor.execute(
            f"SELECT id, flag, n, amount, name, day, ts, uid, doc, tags "
            f"FROM {READ_TABLE} ORDER BY id"
        )
        read = cursor.fetch_arrow_table()
        assert read.num_rows == 2, read
        assert read["id"].to_pylist() == [1, 2], read["id"]
        assert read["flag"].to_pylist() == [True, None], read["flag"]
        assert read["n"].to_pylist() == [10, None], read["n"]
        assert read["name"].to_pylist() == ["one", None], read["name"]
        assert read["tags"].to_pylist() == [["x", "y"], None], read["tags"]
        assert read["amount"].to_pylist() == ["12.3400", None], read["amount"]
        assert read["day"].to_pylist() == [datetime.date(2026, 1, 1), None], read["day"]
        assert read["ts"].to_pylist()[0].isoformat() == "2026-01-01T01:02:03+00:00", (
            read["ts"]
        )
        assert read["uid"].to_pylist() == [
            uuid.UUID("550e8400-e29b-41d4-a716-446655440000"),
            None,
        ], read["uid"]
        assert read["doc"].to_pylist() == ['{"a":1}', None], read["doc"]

        cursor.execute(f"SELECT id FROM {READ_TABLE} WHERE false")
        empty = cursor.fetch_arrow_table()
        assert empty.num_rows == 0, empty

        cursor.execute(f"SELECT name FROM {READ_TABLE} WHERE id = $1", [1])
        parameterized = cursor.fetch_arrow_table()
        assert parameterized["name"].to_pylist() == ["one"], parameterized

        # Write path: ingest modes.
        data = arrow_table()
        cursor.adbc_ingest(CREATE_TABLE, data, mode="create")
        connection.commit()
        assert scalar(f"SELECT count(*) FROM {CREATE_TABLE}") == 2
        assert scalar(f"SELECT name FROM {CREATE_TABLE} WHERE id = 1") == "one"

        cursor.execute(f"CREATE TABLE {APPEND_TABLE} (id BIGINT, amount NUMERIC(18,4))")
        connection.commit()
        decimal_data = pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "amount": pa.array(
                    [decimal.Decimal("1.2500"), decimal.Decimal("2.5000")],
                    pa.decimal128(18, 4),
                ),
            }
        )
        cursor.adbc_ingest(APPEND_TABLE, decimal_data, mode="append")
        connection.commit()
        assert rows(f"SELECT id, amount FROM {APPEND_TABLE} ORDER BY id") == [
            (1, decimal.Decimal("1.2500")),
            (2, decimal.Decimal("2.5000")),
        ]

        cursor.adbc_ingest(REPLACE_TABLE, data, mode="replace")
        connection.commit()
        assert scalar(f"SELECT count(*) FROM {REPLACE_TABLE}") == 2

        cursor.adbc_ingest(CREATE_APPEND_TABLE, data, mode="create_append")
        connection.commit()
        assert scalar(f"SELECT count(*) FROM {CREATE_APPEND_TABLE}") == 2

        cursor.execute(f"CREATE TABLE {ROLLBACK_TABLE} (id BIGINT, val TEXT)")
        connection.commit()
        cursor.adbc_ingest(
            ROLLBACK_TABLE,
            pa.table(
                {"id": pa.array([1], pa.int64()), "val": pa.array(["x"], pa.string())}
            ),
            mode="append",
        )
        connection.rollback()
        assert scalar(f"SELECT count(*) FROM {ROLLBACK_TABLE}") == 0

        # Binary arrays, uuid and jsonb elements reuse the scalar decoders.
        cursor.execute(
            f"""
            CREATE TABLE {ARRAY_TABLE} (
                id BIGINT NOT NULL PRIMARY KEY,
                tags TEXT[],
                nums BIGINT[],
                amounts NUMERIC(10,2)[],
                uids UUID[],
                docs JSONB[]
            )
            """
        )
        connection.commit()
        cursor.adbc_ingest(ARRAY_TABLE, array_table(), mode="append")
        connection.commit()
        assert rows(
            f"SELECT id, tags, nums, amounts, docs FROM {ARRAY_TABLE} ORDER BY id"
        ) == [
            (
                1,
                ["x", None, "z"],
                [1, 2, 3],
                [decimal.Decimal("1.25"), None],
                [{"a": 1}, None],
            ),
            (2, [], None, [], []),
        ]
        cursor.execute(f"SELECT uids, docs FROM {ARRAY_TABLE} ORDER BY id")
        arrays = cursor.fetch_arrow_table()
        assert arrays["uids"].to_pylist() == [
            [uuid.UUID("550e8400-e29b-41d4-a716-446655440000"), None],
            [],
        ], arrays["uids"]
        assert arrays["docs"].to_pylist() == [['{"a":1}', None], []], arrays["docs"]

        # Catalog metadata: tables, columns, primary-key constraints and
        # statistics all come from the ADBC catalog queries.
        objects = (
            connection.adbc_get_objects(
                depth="columns",
                db_schema_filter="public",
                table_name_filter=ARRAY_TABLE,
            )
            .read_all()
            .to_pylist()
        )
        table = find_table(objects, ARRAY_TABLE)
        assert [column["column_name"] for column in table["table_columns"]] == [
            "id",
            "tags",
            "nums",
            "amounts",
            "uids",
            "docs",
        ], table["table_columns"]
        assert table["table_constraints"] == [
            {
                "constraint_name": f"{ARRAY_TABLE}_pkey",
                "constraint_type": "PRIMARY KEY",
                "constraint_column_names": ["id"],
                "constraint_column_usage": None,
            }
        ], table["table_constraints"]

        schema = connection.adbc_get_table_schema(ARRAY_TABLE)
        assert schema.field("id").type == pa.int64()
        assert schema.field("tags").type == pa.list_(pa.string())
        assert schema.field("uids").type == pa.list_(pa.uuid())
        assert schema.field("docs").type == pa.list_(pa.json_())

        statistics = (
            connection.adbc_get_statistics(
                db_schema_filter="public", table_name_filter=ARRAY_TABLE
            )
            .read_all()
            .to_pylist()
        )
        assert statistics[0]["catalog_db_schemas"][0]["db_schema_statistics"] == [], (
            statistics
        )
        assert "table" in connection.adbc_get_table_types()

# `use_copy=false` reads through the extended binary result instead of COPY.
with adbc_driver_postgresql.dbapi.connect(
    DSN, db_kwargs={"adbc.postgresql.use_copy": "false"}
) as connection:
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT id, name FROM {READ_TABLE} ORDER BY id")
        fallback = cursor.fetch_arrow_table()
        assert fallback["name"].to_pylist() == ["one", None], fallback

print(
    "PASS case=adbc-postgres read=copy-binary,extended write=ingest "
    "arrays=ok metadata=ok modes=create,append,replace,create_append"
)
