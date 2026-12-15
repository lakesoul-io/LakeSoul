# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Public SDK upsert/build/read regression for a freshly built ci-unify extension.

Run against the local metadata database selected by LAKESOUL_PG_* or the
SDK's default local test configuration. The freshly built native artifact is
discovered on disk (the CI zigbuild output or the local ``maturin develop``
output) and must equal the imported extension byte for byte, so a stale
installed wheel or an un-recopied artifact fails instead of silently testing
old code. The build-info commit must also match HEAD. Setting
LAKESOUL_TEST_EXTENSION_SHA256 optionally pins the digest explicitly;
LAKESOUL_TEST_EXTENSION_BUILD_INFO optionally pins the build-info string. In CI
with neither a discoverable artifact nor the explicit digest the suite refuses
to run. Missing native capabilities fail the core tests.

Native row deletion has no public non-Spark SDK method. The index-only
``delete_by_primary_keys`` helper is deliberately not used as a native-delete
substitute; explicit vector NULL is covered instead. Lease observations use only
read-only, UUID-prefix-scoped SELECTs through psql, never source-proof changes.
"""

from __future__ import annotations

import gc
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog, _lib
from lakesoul.session import native_session_available

DIM = 8
NLIST = 4
ROWS = 128
SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32())), nullable=True),
        pa.field("payload", pa.int64(), nullable=False),
    ]
)


def _batch(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def _canonical(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda row: row["id"])


def _native_rows(table: Any) -> list[dict[str, Any]]:
    # This has no vector query option or distance ordering: native MOR supplies
    # the visible relation, independently of any index candidate selection.
    with table.scan(batch_size=17, thread_count=1).to_reader() as reader:
        rows = reader.read_all().to_pylist()
    assert len({row["id"] for row in rows}) == len(rows)
    return _canonical(rows)


def _native_fingerprint(table: Any, root: Path) -> tuple[Any, Any, str]:
    # Preserve metadata file precedence as well as the sorted visible values.
    order = tuple(
        (part.bucket_id, tuple(part.partition_info), tuple(part.files))
        for part in table.scan_plan()
    )
    files = []
    for path in sorted(root.rglob("*.vortex")):
        if "_vector_index" in path.parts:
            continue
        files.append(
            (
                str(path.relative_to(root)),
                path.stat().st_size,
                hashlib.sha256(path.read_bytes()).hexdigest(),
            )
        )
    rows = _native_rows(table)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, SCHEMA) as writer:
        writer.write_table(_batch(rows).combine_chunks())
    return order, tuple(files), hashlib.sha256(sink.getvalue()).hexdigest()


def _in_github_ci() -> bool:
    return os.environ.get("GITHUB_ACTIONS") == "true"


# Build outputs that are copied into ``python/src/lakesoul/_lib.abi3.so``.
# The zigbuild entry is what CI workflows produce; the second one is the local
# ``maturin develop --profile test-fast`` output.
_EXTENSION_ARTIFACT_CANDIDATES = (
    "rust/target/x86_64-unknown-linux-gnu/test-fast/liblakesoul_python.so",
    "rust/target/test-fast/liblakesoul_python.so",
)


def _fresh_extension_artifact() -> Path | None:
    root = Path(__file__).resolve().parents[3]
    for relative in _EXTENSION_ARTIFACT_CANDIDATES:
        candidate = root / relative
        if candidate.is_file():
            return candidate
    return None


def _require_current_extension() -> None:
    imported = Path(_lib.__file__)
    actual_digest = hashlib.sha256(imported.read_bytes()).hexdigest()
    expected_digest = os.environ.get("LAKESOUL_TEST_EXTENSION_SHA256")
    if expected_digest:
        assert actual_digest == expected_digest, (
            "imported extension differs from the freshly built native artifact"
        )
    else:
        artifact = _fresh_extension_artifact()
        if artifact is None:
            if _in_github_ci():
                # Never let CI run against an unverified extension: a stale
                # source-tree copy would otherwise pass silently.
                pytest.fail(
                    "CI found neither a freshly built liblakesoul_python.so "
                    "artifact nor LAKESOUL_TEST_EXTENSION_SHA256"
                )
        else:
            artifact_digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
            assert actual_digest == artifact_digest, (
                "imported extension is not the freshly built native artifact: "
                f"{imported} != {artifact}"
            )
    assert native_session_available(), "current extension requires --features ci-unify"
    actual = getattr(_lib, "__build_info__", "")
    expected_info = os.environ.get("LAKESOUL_TEST_EXTENSION_BUILD_INFO")
    if expected_info:
        assert actual == expected_info, (actual, expected_info)
    head = subprocess.run(
        ["git", "-C", str(Path(__file__).resolve().parents[3]), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    reported = re.search(r"\(commit ([0-9a-f]{12,40}),", actual)
    assert reported and head.startswith(reported.group(1)), (actual, head)


def _metadata_connection_settings() -> tuple[str, str, str]:
    """Mirror Rust SDK metadata connection precedence for read-only psql probes."""
    default_url = (
        "jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified"
    )
    default_username = "lakesoul_test"
    default_password = "lakesoul_test"
    config_path = os.environ.get("lakesoul_home")
    if config_path is not None:
        properties: dict[str, str] = {}
        for line in Path(config_path).read_text().splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                properties[key] = value
        return (
            properties.get("lakesoul.pg.url", "").strip() or default_url,
            properties.get("lakesoul.pg.username", default_username),
            properties.get("lakesoul.pg.password", default_password),
        )

    return (
        os.environ.get("LAKESOUL_PG_URL", default_url),
        os.environ.get("LAKESOUL_PG_USERNAME", default_username),
        os.environ.get("LAKESOUL_PG_PASSWORD", default_password),
    )


def _lease_ids(prefix: str, owner: str) -> set[str]:
    """Observe exact-pin lifetime without modifying index/source metadata."""
    psql = shutil.which("psql")
    assert psql, "psql is required for exact-pin release observations"
    configured, username, password = _metadata_connection_settings()
    parsed = urlparse(configured.removeprefix("jdbc:"))
    assert parsed.scheme in {"postgres", "postgresql"}
    assert parsed.hostname in {"localhost", "127.0.0.1", "::1"}, (
        "this regression is restricted to a local test DB"
    )
    env = os.environ.copy()
    env["PGPASSWORD"] = password
    env["PGOPTIONS"] = "-c default_transaction_read_only=on -c statement_timeout=5000"

    def quote(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    sql = (
        "SELECT lease_id FROM index_read_lease WHERE kind='vector' "
        f"AND index_prefix={quote(prefix)} AND owner={quote(owner)}"
    )
    result = subprocess.run(
        [
            psql,
            "-X",
            "--no-psqlrc",
            "-tA",
            "--set=ON_ERROR_STOP=1",
            "--host",
            parsed.hostname,
            "--port",
            str(parsed.port or 5432),
            "--username",
            username,
            "--dbname",
            parsed.path.lstrip("/"),
            "--command",
            sql,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    assert result.returncode == 0, (
        "read-only lease observation failed: " + result.stderr
    )
    return {line.strip() for line in result.stdout.splitlines() if line.strip()}


def _assert_released(
    prefix: str, owner: str, owned_ids: set[str] | None = None
) -> None:
    # Require row deletion, not expiry. Restrict detached-reader checks to the
    # newly created IDs so legitimate shared query-cache pins remain separate.
    deadline = time.monotonic() + 4.0
    while True:
        current = _lease_ids(prefix, owner)
        remaining = current if owned_ids is None else current & owned_ids
        if not remaining:
            return
        assert time.monotonic() < deadline, f"{owner} leaked exact pins {remaining}"
        time.sleep(0.02)


@dataclass
class Fixture:
    catalog: LakeSoulCatalog
    table: Any
    root: Path
    prefix: str
    expected: dict[int, dict[str, Any]]

    def write(self, rows: list[dict[str, Any]]) -> None:
        self.table.write_arrow(_batch(rows), format="vortex", auto_build_index=False)
        self.expected.update({row["id"]: row for row in rows})
        assert _native_rows(self.table) == _canonical(list(self.expected.values()))

    def build(self) -> None:
        before = _native_fingerprint(self.table, self.root)
        result = self.table.build_vector_index(column="vec")
        assert result["status"] == "ok", result
        assert result["partitions_processed"] == result["partitions_total"] == 1
        assert result["details"][0]["shards_succeeded"] == 1
        assert _native_fingerprint(self.table, self.root) == before
        assert _native_rows(self.table) == _canonical(list(self.expected.values()))
        _assert_released(self.prefix, "python-vector-build")

    def search(self, query: list[float], *, session: Any) -> int:
        visible = [row for row in _native_rows(self.table) if row["vec"] is not None]
        truth = min(
            visible,
            key=lambda row: (
                sum((x - y) ** 2 for x, y in zip(row["vec"], query)),
                row["id"],
            ),
        )
        found = self.table.search(
            query,
            column="vec",
            top_k=1,
            rerank="exact",
            nprobe=NLIST,
            exact_overfetch=ROWS + 8,
            columns=["id", "vec", "payload"],
            session=session,
        ).to_pylist()
        assert found == [truth], (found, truth)
        return found[0]["id"]


@pytest.fixture
def fixture(tmp_path: Path):
    _require_current_extension()
    # Lease observations use the same local defaults as the SDK connection.
    assert shutil.which("psql"), "psql is required to observe exact pin release"
    catalog = LakeSoulCatalog.from_env()
    name = f"sdk_upsert_exact_pins_{uuid4().hex}"
    root = tmp_path / name
    table = catalog.create_table(
        name,
        path=root.as_uri(),
        schema=SCHEMA,
        primary_keys=["id"],
        hash_bucket_num=1,
        properties={"index_maintenance": "deferred"},
        vector_index=[
            {
                "column": "vec",
                "dim": DIM,
                "nlist": NLIST,
                "total_bits": 7,
                "metric": "L2",
                "seed": 42,
                "use_faster_config": False,
                "rebuild_mode": "none",
                "gc_enabled": False,
            }
        ],
    )
    state = Fixture(catalog, table, root, str(root / "_vector_index/vec/-5/0"), {})
    try:
        state.write(
            [
                {
                    "id": index,
                    "vec": [10.0 + index * 0.5 + dim / 64.0 for dim in range(DIM)],
                    "payload": index,
                }
                for index in range(ROWS)
            ]
        )
        state.build()
        yield state
    finally:
        catalog.drop_table(name, if_exists=True)


def test_repeated_pk_upserts_manual_build_and_session_runtime_churn(fixture: Fixture):
    for revision, radius in enumerate((-16.0, 0.25, -0.5), start=1):
        # A fixed PK moves between opposite regions of the trained codebook.
        query = [radius + dim / 64.0 for dim in range(DIM)]
        fixture.write([{"id": 7, "vec": query, "payload": 1000 + revision}])
        fixture.build()
        with _detached_vector_reader(fixture.table, query=query, top_k=1) as reader:
            candidate = reader.read_all().to_pylist()
        assert candidate == [fixture.expected[7]], (
            "direct public vector-reader candidates must use the newest vector"
        )
        for _ in range(2):
            with fixture.catalog.session(
                reuse=False, vector_search={"nprobe": NLIST, "rerank": "exact"}
            ) as session:
                assert fixture.search(query, session=session) == 7
        assert _native_rows(fixture.table) == _canonical(
            list(fixture.expected.values())
        )


def test_explicit_null_vector_supersedes_the_old_nearest(fixture: Fixture):
    query = [0.125 + dim / 64.0 for dim in range(DIM)]
    fixture.write([{"id": 7, "vec": query, "payload": 2001}])
    fixture.build()
    with fixture.catalog.session(reuse=False) as session:
        assert fixture.search(query, session=session) == 7
    fixture.write([{"id": 7, "vec": None, "payload": 2002}])
    fixture.build()
    with fixture.catalog.session(reuse=False) as session:
        assert fixture.search(query, session=session) != 7
    assert fixture.expected[7]["vec"] is None


def _detached_vector_reader(
    table: Any, *, query: list[float] | None = None, top_k: int = ROWS
) -> pa.RecordBatchReader:
    # ``_one_reader`` detaches each native reader.stream() from its local owner.
    # This public scan owns only the returned Arrow reader after this function.
    values = [0.0] * DIM if query is None else query
    return (
        table.scan(batch_size=1, thread_count=1)
        .options(
            reader_options={
                "vector_search_column": "vec",
                "vector_search_query": ",".join(str(value) for value in values),
                "vector_search_top_k": str(top_k),
                "vector_search_nprobe": str(NLIST),
                "prefetch_size": "0",
            }
        )
        .to_reader()
    )


def test_detached_vector_reader_closes_exact_pins_after_runtime_churn(fixture: Fixture):
    owner = f"{os.environ.get('HOSTNAME', 'unknown')}:{os.getpid()}"
    frozen = _native_rows(fixture.table)
    for iteration in range(3):
        before_ids = _lease_ids(fixture.prefix, owner)
        reader = _detached_vector_reader(fixture.table)
        try:
            first = reader.read_next_batch()
            # Native MOR may coalesce output regardless of this scan hint.
            # Pin ownership below, before EOF/close, is the lifetime invariant.
            assert 0 < first.num_rows <= ROWS
            owned_ids = _lease_ids(fixture.prefix, owner) - before_ids
            assert owned_ids, (
                "an undrained detached vector stream must retain new exact CID pins"
            )
            # Build another delta on a separate per-call runtime while the old
            # stream and its captured data-file list remain independently alive.
            query = [-2.0 - iteration + dim / 64.0 for dim in range(DIM)]
            fixture.write([{"id": 7, "vec": query, "payload": 3000 + iteration}])
            fixture.build()
            batches = [first, *list(reader)]
            assert _canonical(pa.Table.from_batches(batches).to_pylist()) == frozen
        finally:
            reader.close()
            del reader
            gc.collect()
        _assert_released(fixture.prefix, owner, owned_ids)
        frozen = _native_rows(fixture.table)
        # Also exercise explicit close with unread batches still pending.
        before_ids = _lease_ids(fixture.prefix, owner)
        partial = _detached_vector_reader(fixture.table)
        try:
            partial.read_next_batch()
            owned_ids = _lease_ids(fixture.prefix, owner) - before_ids
            assert owned_ids, "the partially consumed reader must own an exact pin"
        finally:
            partial.close()
            del partial
            gc.collect()
        _assert_released(fixture.prefix, owner, owned_ids)
        # Close before the first FFI get_next too: no generator resumption is
        # available to provide a Tokio context or finish the native producer.
        before_ids = _lease_ids(fixture.prefix, owner)
        unopened = _detached_vector_reader(fixture.table)
        try:
            owned_ids = _lease_ids(fixture.prefix, owner) - before_ids
            assert owned_ids, "an unpolled exported vector reader must own an exact pin"
        finally:
            unopened.close()
            del unopened
            gc.collect()
        _assert_released(fixture.prefix, owner, owned_ids)


def test_sdk_reader_pins_only_selected_vector_requests(tmp_path: Path):
    _require_current_extension()
    catalog = LakeSoulCatalog.from_env()
    name = f"sdk_index_request_gates_{uuid4().hex}"
    root = tmp_path / name
    schema = SCHEMA.append(pa.field("unused_vec", SCHEMA.field("vec").type)).append(
        pa.field("body", pa.string(), nullable=False)
    )
    table = catalog.create_table(
        name,
        path=root.as_uri(),
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=1,
        properties={"index_maintenance": "deferred"},
        vector_index=[
            {
                "column": column,
                "dim": DIM,
                "nlist": NLIST,
                "seed": 42,
                "use_faster_config": False,
                "gc_enabled": False,
            }
            for column in ("vec", "unused_vec")
        ],
        text_index=[{"column": "body"}],
    )
    owner = f"{os.environ.get('HOSTNAME', 'unknown')}:{os.getpid()}"
    prefix = str(root / "_vector_index/vec/-5/0")
    unused_prefix = str(root / "_vector_index/unused_vec/-5/0")
    text_options = {"text_search_column": "body", "text_search_query": "fox"}
    text_ids = [1, 7]

    def reader(options: dict[str, str]) -> pa.RecordBatchReader:
        return (
            table.scan(batch_size=1, thread_count=1)
            .options(reader_options={**text_options, **options})
            .to_reader()
        )

    try:
        rows = []
        for row_id in range(ROWS):
            vector = [10.0 + row_id * 0.5 + dim / 64.0 for dim in range(DIM)]
            rows.append(
                {
                    "id": row_id,
                    "vec": vector,
                    "payload": row_id,
                    "unused_vec": vector,
                    "body": "fox" if row_id in text_ids else "cat",
                }
            )
        table.write_arrow(
            pa.Table.from_pylist(rows, schema=schema),
            format="vortex",
            auto_build_index=False,
        )
        for column in ("vec", "unused_vec"):
            result = table.build_vector_index(column=column)
            assert result["status"] == "ok", result
            assert result["details"][0]["shards_succeeded"] == 1
        result = table.build_text_index(column="body")
        assert result["status"] == "ok", result

        for vector_options in (
            {},
            {"vector_search_column": "vec"},
            {"vector_search_requests": "invalid json"},
            {"vector_search_requests": json.dumps([{"column": "vec"}])},
            {"vector_search_requests": "[]"},
        ):
            before = _lease_ids(prefix, owner)
            with reader(vector_options) as text_reader:
                assert not (_lease_ids(prefix, owner) - before), vector_options
                assert (
                    sorted(text_reader.read_all().column("id").to_pylist()) == text_ids
                )

        # Both columns have published indexes. A valid list selects just vec
        # even when a second, complete shorthand request is also present.
        before = _lease_ids(prefix, owner)
        unused_before = _lease_ids(unused_prefix, owner)
        query = ",".join(["0"] * DIM)
        with reader(
            {
                "vector_search_requests": json.dumps(
                    [{"column": "vec", "query": query, "top_k": ROWS}]
                ),
                "vector_search_column": "unused_vec",
                "vector_search_query": query,
                "vector_search_nprobe": str(NLIST),
            }
        ) as mixed_reader:
            first = mixed_reader.read_next_batch()
            owned_ids = _lease_ids(prefix, owner) - before
            assert owned_ids
            assert not (_lease_ids(unused_prefix, owner) - unused_before)
            batches = [first, *list(mixed_reader)]
            assert (
                sorted(pa.Table.from_batches(batches).column("id").to_pylist())
                == text_ids
            )
        _assert_released(prefix, owner, owned_ids)
    finally:
        catalog.drop_table(name, if_exists=True)
