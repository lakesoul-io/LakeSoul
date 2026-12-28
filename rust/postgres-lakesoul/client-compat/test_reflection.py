# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""SQLAlchemy Inspector and Table reflection through both dialects.

Except for LakeSoul's own index methods, every expectation here also holds on
PostgreSQL, so the file can be run against a reference server.
"""

from __future__ import annotations

from contextlib import closing
from decimal import Decimal

import pytest
from conftest import connect, unique_table

sqlalchemy = pytest.importorskip("sqlalchemy")
from sqlalchemy import MetaData, Table, inspect, text  # noqa: E402
from sqlalchemy.dialects import postgresql  # noqa: E402
from sqlalchemy.exc import NoSuchTableError  # noqa: E402


def execute(*statements: str) -> None:
    with closing(connect("psycopg3")) as connection:
        for statement in statements:
            connection.execute(statement)


@pytest.fixture
def same_named_tables(table_factory, schema_factory):
    """`public.<name>` and `<schema>.<name>` with different definitions."""
    name = table_factory(
        "tenant bigint, id bigint, name varchar(20) NOT NULL, amount numeric(10,2), "
        "PRIMARY KEY (tenant, id)",
        "client_reflect",
    )
    schema = schema_factory()
    execute(
        f"CREATE TABLE {schema}.{name} "
        "(uid uuid PRIMARY KEY, label text NOT NULL, tags text[])",
        f"COMMENT ON TABLE {name} IS 'in public'",
        f"COMMENT ON TABLE {schema}.{name} IS 'in the custom schema'",
        f"COMMENT ON COLUMN {schema}.{name}.label IS 'a label'",
    )
    return name, schema


def test_schema_and_table_names(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    inspector = inspect(sqlalchemy_engine)
    schemas = inspector.get_schema_names()
    assert {"public", schema} <= set(schemas)
    assert not [found for found in schemas if found.startswith("pg_")]
    assert inspector.default_schema_name == "public"
    # The bare listing is what `search_path` finds: public's table, once.
    assert inspector.get_table_names().count(name) == 1
    assert inspector.get_table_names(schema=schema) == [name]
    assert inspector.has_table(name)
    assert inspector.has_table(name, schema=schema)
    assert not inspector.has_table(unique_table("missing"))


@pytest.mark.parametrize("qualified", [False, True], ids=["bare", "public"])
def test_columns_of_the_public_table(sqlalchemy_engine, same_named_tables, qualified):
    name, _ = same_named_tables
    schema = "public" if qualified else None
    columns = inspect(sqlalchemy_engine).get_columns(name, schema=schema)
    assert [(column["name"], column["nullable"]) for column in columns] == [
        ("tenant", False),
        ("id", False),
        ("name", False),
        ("amount", True),
    ]
    types = [column["type"] for column in columns]
    assert isinstance(types[0], sqlalchemy.BIGINT)
    assert isinstance(types[2], sqlalchemy.VARCHAR) and types[2].length == 20
    assert isinstance(types[3], sqlalchemy.NUMERIC)
    assert (types[3].precision, types[3].scale) == (10, 2)


def test_columns_of_the_custom_schema_table(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    columns = inspect(sqlalchemy_engine).get_columns(name, schema=schema)
    assert [
        (column["name"], column["nullable"], column["comment"]) for column in columns
    ] == [("uid", False, None), ("label", False, "a label"), ("tags", True, None)]
    assert isinstance(columns[0]["type"], sqlalchemy.UUID)
    assert isinstance(columns[2]["type"], postgresql.ARRAY)
    assert isinstance(columns[2]["type"].item_type, sqlalchemy.TEXT)


def test_keys_belong_to_their_own_schema(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    inspector = inspect(sqlalchemy_engine)
    for reflected_schema, columns in [
        (None, ["tenant", "id"]),
        ("public", ["tenant", "id"]),
        (schema, ["uid"]),
    ]:
        key = inspector.get_pk_constraint(name, schema=reflected_schema)
        assert key["constrained_columns"] == columns
        assert key["name"] == f"{name}_pkey"
        assert inspector.get_indexes(name, schema=reflected_schema) == []
        assert inspector.get_foreign_keys(name, schema=reflected_schema) == []
        assert inspector.get_unique_constraints(name, schema=reflected_schema) == []
        assert inspector.get_check_constraints(name, schema=reflected_schema) == []


def test_key_order_differs_from_column_order(sqlalchemy_engine, table_factory):
    name = table_factory("a bigint, b text, c bigint, PRIMARY KEY (c, a)")
    key = inspect(sqlalchemy_engine).get_pk_constraint(name)
    assert key["constrained_columns"] == ["c", "a"]


def test_table_without_a_key(sqlalchemy_engine, table_factory):
    name = table_factory("a bigint, b text")
    key = inspect(sqlalchemy_engine).get_pk_constraint(name)
    assert key["constrained_columns"] == []


def test_table_comments(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    inspector = inspect(sqlalchemy_engine)
    assert inspector.get_table_comment(name) == {"text": "in public"}
    assert inspector.get_table_comment(name, schema=schema) == {
        "text": "in the custom schema"
    }


def test_autoload_and_reflect(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    public = Table(name, MetaData(), autoload_with=sqlalchemy_engine)
    assert [column.name for column in public.primary_key] == ["tenant", "id"]
    assert len(public.columns) == 4

    metadata = MetaData()
    metadata.reflect(sqlalchemy_engine, schema=schema)
    assert list(metadata.tables) == [f"{schema}.{name}"]
    custom = metadata.tables[f"{schema}.{name}"]
    assert [column.name for column in custom.primary_key] == ["uid"]

    with sqlalchemy_engine.begin() as connection:
        connection.execute(
            public.insert().values(
                tenant=1, id=2, name="alice", amount=Decimal("12345678.91")
            )
        )
        row = connection.execute(sqlalchemy.select(public)).one()
        assert tuple(row) == (1, 2, "alice", Decimal("12345678.91"))


def test_multi_table_reflection(sqlalchemy_engine, table_factory):
    first = table_factory("id bigint PRIMARY KEY")
    second = table_factory("id bigint, k bigint, PRIMARY KEY (k)")
    keys = inspect(sqlalchemy_engine).get_multi_pk_constraint(
        filter_names=[first, second]
    )
    assert {name: key["constrained_columns"] for (_, name), key in keys.items()} == {
        first: ["id"],
        second: ["k"],
    }


def test_missing_table(sqlalchemy_engine):
    missing = unique_table("missing")
    inspector = inspect(sqlalchemy_engine)
    with pytest.raises(NoSuchTableError):
        inspector.get_columns(missing)
    with pytest.raises(NoSuchTableError):
        Table(missing, MetaData(), autoload_with=sqlalchemy_engine)


def test_visibility_follows_the_search_path(sqlalchemy_engine, same_named_tables):
    name, schema = same_named_tables
    with sqlalchemy_engine.connect() as connection:
        connection.execute(text(f"SET search_path TO {schema}, public"))
        columns = inspect(connection).get_columns(name)
        assert [column["name"] for column in columns] == ["uid", "label", "tags"]
        connection.execute(text("RESET search_path"))
        connection.commit()


def test_visibility_on_a_fresh_connection(same_named_tables):
    """`pg_table_is_visible` needs no earlier catalog query or index."""
    name, schema = same_named_tables
    query = (
        "SELECT n.nspname, pg_catalog.pg_table_is_visible(c.oid) "
        "FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relname = %s"
    )
    with closing(connect("psycopg3")) as connection:
        found = dict(connection.execute(query, (name,)).fetchall())
        assert found == {"public": True, schema: False}
        connection.execute(f"SET search_path TO {schema}")
        found = dict(connection.execute(query, (name,)).fetchall())
        assert found == {"public": False, schema: True}


@pytest.mark.parametrize(
    "function", ["pg_table_is_visible", "pg_catalog.pg_table_is_visible"]
)
def test_visibility_of_integer_oids(function, table_factory):
    name = table_factory("id bigint PRIMARY KEY")
    with closing(connect("psycopg3")) as connection:
        # No relation has these OIDs. This is the connection's first query.
        row = connection.execute(f"SELECT {function}(0), {function}(2147483000)")
        assert row.fetchone() == (None, None)
        (oid,) = connection.execute(
            "SELECT oid FROM pg_catalog.pg_class WHERE relname = %s", (name,)
        ).fetchone()
        row = connection.execute(f"SELECT {function}({oid}), {function}(%s)", (oid,))
        assert row.fetchone() == (True, True)


def test_tables_and_indexes_shadow_each_other(is_lakesoul, schema_factory):
    """One name as an index, a table and a temporary table."""
    first, second = schema_factory(), schema_factory()
    name = unique_table("shadowed")
    execute(
        f"CREATE TABLE {first}.parent (x bigint PRIMARY KEY, v text)",
        f"CREATE TABLE {second}.{name} (x int)",
        f"CREATE INDEX {name} ON {first}.parent "
        f"USING {'gin' if is_lakesoul else 'btree'} (v)",
    )
    # PostgreSQL numbers its temporary schemas.
    query = (
        "SELECT CASE WHEN n.nspname LIKE 'pg_temp%%' THEN 'pg_temp' "
        "ELSE n.nspname END FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relname = %s AND pg_catalog.pg_table_is_visible(c.oid)"
    )
    with closing(connect("psycopg3")) as connection:

        def visible(*path):
            connection.execute(f"SET search_path TO {', '.join(path)}")
            return [schema for (schema,) in connection.execute(query, (name,))]

        assert visible(first, second, "public") == [first]
        assert visible(second, first, "public") == [second]
        connection.execute(f"CREATE TEMP TABLE {name} (z int)")
        # The temporary schema comes first unless the path places it.
        assert visible(first, second) == ["pg_temp"]
        assert visible(first, "pg_temp", second) == [first]
        assert visible(second, "pg_temp", first) == [second]
        assert visible("pg_temp", first) == ["pg_temp"]


@pytest.fixture
def indexed_table(is_lakesoul, table_factory):
    if not is_lakesoul:
        pytest.skip("hnsw and gin over text are LakeSoul index methods")
    name = table_factory(
        "id bigint PRIMARY KEY, body text, l2 vector(3), ip vector(3)",
        "client_reflect_index",
    )
    execute(
        f"CREATE INDEX {name}_body ON {name} USING gin (body)",
        f"CREATE INDEX {name}_l2 ON {name} USING hnsw (l2)",
        f"CREATE INDEX {name}_ip ON {name} USING hnsw (ip vector_ip_ops)",
    )
    return name


def test_non_empty_indexes(sqlalchemy_engine, indexed_table):
    name = indexed_table
    inspector = inspect(sqlalchemy_engine)
    indexes = {index["name"]: index for index in inspector.get_indexes(name)}
    assert {
        index: (
            found["column_names"],
            found["unique"],
            found["dialect_options"]["postgresql_using"],
            found["dialect_options"].get("postgresql_ops"),
        )
        for index, found in indexes.items()
    } == {
        f"{name}_body": (["body"], False, "gin", None),
        f"{name}_l2": (["l2"], False, "hnsw", None),
        f"{name}_ip": (["ip"], False, "hnsw", {"ip": "vector_ip_ops"}),
    }
    assert inspector.get_pk_constraint(name)["constrained_columns"] == ["id"]


def test_indexes_of_a_same_named_table(
    sqlalchemy_engine, indexed_table, schema_factory
):
    name = indexed_table
    schema = schema_factory()
    execute(
        f"CREATE TABLE {schema}.{name} (id bigint PRIMARY KEY, title text)",
        f"CREATE INDEX {name}_title ON {schema}.{name} USING gin (title)",
    )
    inspector = inspect(sqlalchemy_engine)
    found = inspector.get_indexes(name, schema=schema)
    assert [(index["name"], index["column_names"]) for index in found] == [
        (f"{name}_title", ["title"])
    ]
    assert len(inspector.get_indexes(name)) == 3


def test_reflected_index_can_be_recreated(sqlalchemy_engine, indexed_table):
    table = Table(indexed_table, MetaData(), autoload_with=sqlalchemy_engine)
    index = next(i for i in table.indexes if i.name == f"{indexed_table}_ip")
    # LakeSoul refuses CREATE INDEX inside a transaction block.
    engine = sqlalchemy_engine.execution_options(isolation_level="AUTOCOMMIT")
    with engine.connect() as connection:
        index.drop(connection)
        assert len(inspect(connection).get_indexes(indexed_table)) == 2
        index.create(connection)
        assert len(inspect(connection).get_indexes(indexed_table)) == 3


def test_removed_projections_keep_unrelated_parameters(table_factory):
    """Parameters of a projection the server drops must not shift the others."""
    name = table_factory("id bigint PRIMARY KEY, label text")
    query = (
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod), "
        "(SELECT d.adnum + %s::int FROM pg_catalog.pg_attrdef d "
        "WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef), %s::text "
        "FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
        "WHERE c.relname = %s::text AND a.attnum > %s::smallint ORDER BY a.attnum"
    )
    with closing(connect("psycopg3")) as connection:
        numbered = query % ("$1", "$2", "$3", "$4")
        connection.pgconn.prepare(b"", numbered.encode())
        described = connection.pgconn.describe_prepared(b"")
        types = [described.param_type(i) for i in range(described.nparams)]
        assert types == [23, 25, 25, 21]
        rows = connection.execute(query, (7, "marker", name, 1)).fetchall()
    assert rows == [("label", "text", None, "marker")]


@pytest.mark.parametrize("dialect", ["psycopg2", "psycopg3"])
def test_catalog_vectors_expand_in_lockstep(dialect, table_factory):
    name = table_factory("a bigint, b text, c bigint, PRIMARY KEY (c, a)")
    with closing(connect(dialect)) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT unnest(i.indkey), generate_subscripts(i.indkey, 1), "
                "'unnest(i.indkey)' FROM pg_catalog.pg_index i "
                "JOIN pg_catalog.pg_class t ON t.oid = i.indrelid "
                "WHERE t.relname = %s AND i.indisprimary",
                (name,),
            )
            assert cursor.fetchall() == [
                (3, 0, "unnest(i.indkey)"),
                (1, 1, "unnest(i.indkey)"),
            ]


def test_pattern_escape_in_catalog_queries():
    query = (
        "SELECT relname FROM pg_catalog.pg_class "
        "WHERE relname LIKE %s::text || '%%' ESCAPE '/' ORDER BY relname"
    )
    with closing(connect("psycopg3")) as connection:
        escaped = connection.execute(query, ("pg/_am",)).fetchall()
        assert ("pg_am",) in escaped
        assert connection.execute(query, ("pg//am",)).fetchall() == []
        # An unescaped underscore still matches any character.
        assert ("pg_am",) in connection.execute(query, ("p__am",)).fetchall()
