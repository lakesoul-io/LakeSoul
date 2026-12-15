# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Regression: catalog query sessions inherit the catalog IO configuration.

``LakeSoulCatalog.from_env(object_store_options=..., warehouse_prefix=...)``
is how object-store tables are configured.  The write path honoured those
options but the query session used by ``LakeSoulTable.search``/``sql`` did
not, so an S3 table was writable but not searchable.  These tests pin the
forwarding contract without needing a live object store.
"""

from __future__ import annotations

import lakesoul.catalog as catalog_module
from lakesoul import LakeSoulCatalog

OPTIONS = {
    "fs.s3a.endpoint": "http://127.0.0.1:9000",
    "fs.s3a.bucket": "test-bucket",
    "fs.s3a.access.key": "key",
    "fs.s3a.secret.key": "secret",
    "fs.s3a.path.style.access": "true",
}


class _FakeSession:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


def _catalog(monkeypatch, **kwargs) -> LakeSoulCatalog:
    monkeypatch.setattr(catalog_module, "LakeSoulSession", _FakeSession)
    return LakeSoulCatalog(_client=object(), **kwargs)


def test_session_forwards_object_store_options_and_warehouse(monkeypatch):
    cat = _catalog(
        monkeypatch,
        object_store_options=OPTIONS,
        warehouse_prefix="s3://test-bucket",
    )
    session = cat.session(reuse=False)
    assert session.kwargs["object_store_options"] == OPTIONS
    assert session.kwargs["warehouse_prefix"] == "s3://test-bucket"


def test_session_omits_io_options_when_catalog_has_none(monkeypatch):
    cat = _catalog(monkeypatch)
    session = cat.session(reuse=False)
    assert "object_store_options" not in session.kwargs
    assert "warehouse_prefix" not in session.kwargs


def test_explicit_session_options_win(monkeypatch):
    cat = _catalog(
        monkeypatch,
        object_store_options=OPTIONS,
        warehouse_prefix="s3://catalog-bucket",
    )
    explicit = {"fs.s3a.endpoint": "http://other:9000"}
    session = cat.session(
        reuse=False,
        object_store_options=explicit,
        warehouse_prefix="s3://session-bucket",
    )
    assert session.kwargs["object_store_options"] == explicit
    assert session.kwargs["warehouse_prefix"] == "s3://session-bucket"


def test_reused_session_is_cached(monkeypatch):
    cat = _catalog(monkeypatch, object_store_options=OPTIONS)
    first = cat.session()
    second = cat.session()
    assert first is second
    assert first.kwargs["object_store_options"] == OPTIONS
