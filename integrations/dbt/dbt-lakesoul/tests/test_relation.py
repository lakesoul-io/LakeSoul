# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.lakesoul.connections import LakesoulCredentials
from dbt.adapters.lakesoul.relation import LakesoulRelation


def _credentials(**overrides):
    values = {
        "database": "default",
        "schema": "public",
        "host": "127.0.0.1",
        "user": "lakesoul",
        "password": "secret",
        "port": 5432,
    }
    values.update(overrides)
    return LakesoulCredentials(**values)


def test_schema_is_normalized_to_public():
    credentials = _credentials(schema="PUBLIC")
    assert credentials.schema == "public"
    assert credentials.type == "lakesoul"


def test_custom_schema_is_kept():
    credentials = _credentials(schema="analytics")
    assert credentials.schema == "analytics"


def test_missing_database_is_rejected():
    with pytest.raises(DbtRuntimeError, match="database name"):
        _credentials(database="")


def test_relation_renders_without_database():
    relation = LakesoulRelation.create(
        database="default",
        schema="public",
        identifier="orders",
        quote_policy={"database": False, "schema": False, "identifier": False},
    )
    assert relation.render() == "public.orders"


def test_relation_keeps_another_namespace(monkeypatch):
    monkeypatch.setattr(LakesoulRelation, "target_database", "default")
    relation = LakesoulRelation.create(
        database="other",
        schema="public",
        identifier="orders",
        quote_policy={"database": False, "schema": False, "identifier": False},
    )
    assert relation.render() == "other.public.orders"


def test_relation_renders_custom_schema():
    relation = LakesoulRelation.create(
        database="default",
        schema="analytics",
        identifier="orders",
        quote_policy={"database": False, "schema": False, "identifier": False},
    )
    assert relation.render() == "analytics.orders"


def test_relation_rejects_unquoted_identifier():
    with pytest.raises(DbtRuntimeError, match="lowercase, unquoted relation"):
        LakesoulRelation.create(
            database="default",
            schema="public",
            identifier="Orders",
        )


def test_relation_rejects_identifier_with_punctuation():
    with pytest.raises(DbtRuntimeError, match="lowercase, unquoted relation"):
        LakesoulRelation.create(
            database="default",
            schema="public",
            identifier="orders-v2",
        )
