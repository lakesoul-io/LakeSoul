#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""End-to-end test for the Rust compaction -> discard -> clean chain.

The test builds a scratch table and a self-contained metadata mirror in the
metadata database, runs ``lakesoul worker`` and ``lakesoul
background_maintenance`` until the table is compacted and the cleaner deletes
the retired files, then checks that the table still reads.

Compaction discovery runs on the IVM path (``--compaction-discovery ivm``):
the test asserts the maintenance log reports the discovery views ready (no
fallback to the SQL scan) and that the eleven ``compaction_*`` views exist
in the mirror namespace with IVM view specs registered.

It expects the in-tree Python package (``python/src`` plus the built
``_lib.abi3.so``), PostgreSQL initialized with ``meta_init.sql`` and a RustFS
bucket.  The workflow ``rust-compaction-clean-e2e.yml`` provides all three.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse

import compaction_clean_e2e as scenarios
import pyarrow as pa
from lakesoul import LakeSoulCatalog
from lakesoul.metadata.generated import entity_pb2

ROOT = Path(__file__).resolve().parents[2]

PG_URL = os.environ.get(
    "LAKESOUL_PG_URL",
    "jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified",
)
PG_USER = os.environ.get("LAKESOUL_PG_USERNAME", "lakesoul_test")
PG_PASS = os.environ.get("LAKESOUL_PG_PASSWORD", "lakesoul_test")

ENDPOINT = os.environ.get("RUSTFS_ENDPOINT", "http://127.0.0.1:9000")
ACCESS_KEY = os.environ.get("RUSTFS_ACCESS_KEY", "rustfsadmin")
SECRET_KEY = os.environ.get("RUSTFS_SECRET_KEY", "rustfsadmin")
BUCKET = os.environ.get("LAKESOUL_TEST_S3_BUCKET", "lakesoul-test-bucket")

WORKER_BIN = os.environ.get(
    "LAKESOUL_WORKER_BIN", str(ROOT / "rust/target/test-fast/lakesoul")
)
MAINTENANCE_BIN = os.environ.get(
    "LAKESOUL_MAINTENANCE_BIN", str(ROOT / "rust/target/test-fast/lakesoul")
)

ARTIFACT_DIR = Path(
    os.environ.get("E2E_ARTIFACT_DIR", "/tmp/rust-compaction-clean-e2e")
)

# Exercise the pk-locator disk cache the way the Helm deployment runs it
# (LAKESOUL_CACHE on a mounted volume); operators can still override by
# exporting their own values before launching the script.
os.environ.setdefault("LAKESOUL_CACHE", "1")
os.environ.setdefault("LAKESOUL_CACHE_PATH", str(ARTIFACT_DIR / "lakesoul-cache"))
os.environ.setdefault("LAKESOUL_CACHE_SIZE", "1GiB")
# The IVM runtime sessions build object-store configs from table metadata
# alone (bucket only); endpoint and credentials come from the env, exactly
# like the Helm warehouseEnv on the real deployment.
os.environ.setdefault("AWS_ENDPOINT", ENDPOINT)
os.environ.setdefault("AWS_ACCESS_KEY_ID", ACCESS_KEY)
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
os.environ.setdefault("AWS_BUCKET", BUCKET)
os.environ.setdefault("AWS_REGION", "us-east-1")
ROUNDS = int(os.environ.get("E2E_ROUNDS", "12"))
BATCH_ROWS = 100
MIRROR_LAG_INITIAL_ROUNDS = 8
# Worker ports must stay below Linux's default ephemeral range
# (32768-60999): outbound connections pick local ports from that range, so a
# fixed port inside it can fail to bind with EADDRINUSE on a busy runner.
WORKER_PORT = int(os.environ.get("E2E_WORKER_PORT", "25151"))
WORKER_METRICS_PORT = int(os.environ.get("E2E_WORKER_METRICS_PORT", "19191"))
TIMEOUT = int(os.environ.get("E2E_TIMEOUT_SECONDS", "180"))

RUN_ID = uuid.uuid4().hex
PREFIX = f"rust-compaction-clean-e2e/{RUN_ID}"
WAREHOUSE = f"s3://{BUCKET}/{PREFIX}/warehouse"
S3_OPTIONS = {
    "fs.s3a.endpoint": ENDPOINT,
    "fs.s3a.access.key": ACCESS_KEY,
    "fs.s3a.secret.key": SECRET_KEY,
    "fs.s3a.path.style.access": "true",
}

DEMO_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("value", pa.string()),
        pa.field("ts", pa.int64()),
    ]
)

TABLE_INFO_SCHEMA = pa.schema(
    [
        pa.field("table_id", pa.string(), nullable=False),
        pa.field("table_namespace", pa.string()),
        pa.field("table_name", pa.string()),
        pa.field("table_path", pa.string()),
        pa.field("table_schema", pa.string()),
        pa.field("properties", pa.string()),
        pa.field("partitions", pa.string()),
        pa.field("domain", pa.string()),
        pa.field("table_schema_arrow_ipc", pa.binary()),
        pa.field("table_schema_arrow_ipc_json_hash", pa.string()),
        pa.field("creator", pa.string()),
        pa.field("rowKinds", pa.string()),
    ]
)
PARTITION_INFO_SCHEMA = pa.schema(
    [
        pa.field("table_id", pa.string(), nullable=False),
        pa.field("partition_desc", pa.string(), nullable=False),
        pa.field("version", pa.int32(), nullable=False),
        pa.field("commit_op", pa.string()),
        pa.field("timestamp", pa.int64()),
        pa.field("snapshot", pa.string()),
        pa.field("expression", pa.string()),
        pa.field("domain", pa.string()),
        pa.field("pinned", pa.bool_(), nullable=False),
        pa.field("rowKinds", pa.string()),
    ]
)
DATA_COMMIT_INFO_SCHEMA = pa.schema(
    [
        pa.field("table_id", pa.string(), nullable=False),
        pa.field("partition_desc", pa.string(), nullable=False),
        pa.field("commit_id", pa.string(), nullable=False),
        pa.field("file_ops", pa.string()),
        pa.field("commit_op", pa.string()),
        pa.field("committed", pa.bool_()),
        pa.field("timestamp", pa.int64()),
        pa.field("domain", pa.string()),
        pa.field("pinned", pa.bool_(), nullable=False),
        pa.field("rowKinds", pa.string()),
    ]
)


def log(message: str) -> None:
    print(f"[rust-compaction-clean-e2e] {message}", flush=True)


def pg_endpoint() -> tuple[str, int, str]:
    url = PG_URL.removeprefix("jdbc:")
    parsed = urlparse(url)
    if not parsed.hostname:
        raise RuntimeError(f"invalid LAKESOUL_PG_URL: {PG_URL}")
    return (
        parsed.hostname,
        parsed.port or 5432,
        parsed.path.lstrip("/") or "lakesoul_test",
    )


def psql(sql: str) -> str:
    host, port, database = pg_endpoint()
    env = os.environ.copy()
    env["PGPASSWORD"] = PG_PASS
    command = [
        "psql",
        "-X",
        "--no-psqlrc",
        "-v",
        "ON_ERROR_STOP=1",
        "-tA",
        "-h",
        host,
        "-p",
        str(port),
        "-U",
        PG_USER,
        "-d",
        database,
    ]
    result = subprocess.run(command, input=sql, text=True, capture_output=True, env=env)
    if result.returncode:
        raise RuntimeError(
            f"psql failed ({result.returncode}):\n{result.stderr}\nSQL:\n{sql}"
        )
    return result.stdout.strip()


def wait_port(
    host: str,
    port: int,
    timeout: float = 30.0,
    process: subprocess.Popen | None = None,
    log_name: str = "worker",
) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if process is not None and process.poll() is not None:
            tail = "\n".join(read_log(log_name).splitlines()[-80:])
            raise RuntimeError(
                f"process exited rc={process.returncode} before port "
                f"{host}:{port} opened\n--- {log_name}.log (last 80 lines) ---\n{tail}"
            )
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    tail = "\n".join(read_log(log_name).splitlines()[-80:])
    raise RuntimeError(
        f"port {host}:{port} did not open\n--- {log_name}.log (last 80 lines) ---\n{tail}"
    )


def start_process(command: list[str], name: str) -> tuple[subprocess.Popen, object]:
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    log_path = ARTIFACT_DIR / f"{name}.log"
    log(f"starting {name}: {' '.join(command)} (log: {log_path})")
    handle = open(log_path, "wb")
    process = subprocess.Popen(
        command,
        stdout=handle,
        stderr=subprocess.STDOUT,
        env=os.environ.copy(),
    )
    return process, handle


def stop_process(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.send_signal(signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _process_state(process: subprocess.Popen) -> str:
    try:
        return Path(f"/proc/{process.pid}/stat").read_text().split()[2]
    except (OSError, IndexError):
        return "?"


def pause_process(process: subprocess.Popen | None, name: str) -> None:
    if process is None or process.poll() is not None:
        raise RuntimeError(f"{name} is not running")
    process.send_signal(signal.SIGSTOP)
    deadline = time.time() + 5
    while time.time() < deadline and _process_state(process) != "T":
        time.sleep(0.05)
    log(f"paused {name}")


def resume_process(process: subprocess.Popen | None, name: str) -> None:
    if process is None or process.poll() is not None:
        raise RuntimeError(f"{name} is not running")
    process.send_signal(signal.SIGCONT)
    log(f"resumed {name}")


def uuid_string(value) -> str:
    bits = ((int(value.high) & 0xFFFFFFFFFFFFFFFF) << 64) | (
        int(value.low) & 0xFFFFFFFFFFFFFFFF
    )
    return str(uuid.UUID(int=bits))


def write_rows(table, rows: list[dict]) -> None:
    if rows:
        table.write_arrow(
            pa.Table.from_pylist(rows, schema=table.schema), format="parquet"
        )


def create_mirror_tables(catalog: LakeSoulCatalog) -> dict:
    tables = {}
    for name, schema, keys in (
        ("table_info", TABLE_INFO_SCHEMA, ["table_id"]),
        (
            "partition_info",
            PARTITION_INFO_SCHEMA,
            ["table_id", "partition_desc", "version"],
        ),
        (
            "data_commit_info",
            DATA_COMMIT_INFO_SCHEMA,
            ["table_id", "partition_desc", "commit_id"],
        ),
    ):
        catalog.drop_table(name, namespace="lakesoul_meta", if_exists=True)
        tables[name] = catalog.create_table(
            name,
            path=f"s3://{BUCKET}/{PREFIX}/mirror/lakesoul_meta/{name}",
            schema=schema,
            namespace="lakesoul_meta",
            primary_keys=keys,
            hash_bucket_num=4,
            properties={"file_format": "parquet"},
        )
    return tables


def seed_mirror(catalog: LakeSoulCatalog, mirror: dict, table_name: str) -> None:
    client = catalog._client
    info = client.get_table_info_by_name(table_name, "default")
    partitions = client.get_partition_info_by_table_id(info.table_id)

    table_info_row = {
        "table_id": info.table_id,
        "table_namespace": info.table_namespace,
        "table_name": info.table_name,
        "table_path": info.table_path,
        "table_schema": info.table_schema,
        "properties": info.properties,
        "partitions": info.partitions,
        "domain": info.domain,
        "table_schema_arrow_ipc": info.table_schema_arrow_ipc,
        "table_schema_arrow_ipc_json_hash": getattr(
            info, "table_schema_arrow_ipc_json_hash", ""
        ),
        "creator": getattr(info, "creator", PG_USER),
        "rowKinds": "insert",
    }

    commit_rows: dict[tuple[str, str], dict] = {}
    partition_rows = []
    for partition in partitions:
        snapshot = list(partition.snapshot)
        commits = client.list_data_commit_info(
            info.table_id, partition.partition_desc, snapshot
        )
        for commit in commits:
            key = (commit.partition_desc, uuid_string(commit.commit_id))
            commit_rows[key] = {
                "table_id": commit.table_id,
                "partition_desc": commit.partition_desc,
                "commit_id": key[1],
                "file_ops": json.dumps(
                    [
                        {
                            "path": file.path,
                            "file_op": entity_pb2.FileOp.Name(file.file_op),
                            "size": file.size,
                            "file_exist_cols": file.file_exist_cols,
                        }
                        for file in commit.file_ops
                    ]
                ),
                "commit_op": entity_pb2.CommitOp.Name(commit.commit_op),
                "committed": True,
                "timestamp": commit.timestamp,
                "domain": commit.domain,
                "pinned": getattr(commit, "pinned", False),
                "rowKinds": "insert",
            }
        partition_rows.append(
            {
                "table_id": partition.table_id,
                "partition_desc": partition.partition_desc,
                "version": partition.version,
                "commit_op": entity_pb2.CommitOp.Name(partition.commit_op),
                "timestamp": partition.timestamp,
                "snapshot": json.dumps([uuid_string(value) for value in snapshot]),
                "expression": partition.expression,
                "domain": partition.domain,
                "pinned": getattr(partition, "pinned", False),
                "rowKinds": "insert",
            }
        )

    write_rows(mirror["data_commit_info"], list(commit_rows.values()))
    write_rows(mirror["partition_info"], partition_rows)
    write_rows(mirror["table_info"], [table_info_row])
    log(
        f"mirrored {info.table_id}: {len(partition_rows)} partitions, "
        f"{len(commit_rows)} commits"
    )


def seed_synthetic_mirror(mirror, spec: dict) -> None:
    """Replicate hand-inserted PG metadata into the mirror tables.

    The update-commit scenario inserts its metadata directly into
    source PG; mirror-based cleanup discovery needs the same rows in
    ``lakesoul_meta`` (what the production sync loop would land).
    """
    table_id = spec["table_id"]
    partition_desc = spec["partition_desc"]
    write_rows(
        mirror["table_info"],
        [
            {
                "table_id": table_id,
                "table_namespace": "default",
                "table_name": spec["table_name"],
                "table_path": spec["table_path"],
                "table_schema": "[]",
                "properties": "{}",
                "partitions": ";",
                "domain": "public",
                "rowKinds": "insert",
            }
        ],
    )
    write_rows(
        mirror["data_commit_info"],
        [
            {
                "table_id": table_id,
                "partition_desc": partition_desc,
                "commit_id": commit["commit_id"],
                "file_ops": json.dumps(
                    [
                        {
                            "path": path,
                            "file_op": op,
                            "size": 1,
                            "file_exist_cols": "id",
                        }
                        for path, op in commit["ops"]
                    ]
                ),
                "commit_op": commit["commit_op"],
                "committed": True,
                "timestamp": commit["timestamp"],
                "domain": "public",
                "pinned": False,
                "rowKinds": "insert",
            }
            for commit in spec["commits"]
        ],
    )
    write_rows(
        mirror["partition_info"],
        [
            {
                "table_id": table_id,
                "partition_desc": partition_desc,
                "version": partition["version"],
                "commit_op": partition["commit_op"],
                "timestamp": partition["timestamp"],
                "snapshot": json.dumps([partition["commit_id"]]),
                "domain": "public",
                "pinned": False,
                "rowKinds": "insert",
            }
            for partition in spec["partitions"]
        ],
    )
    log(f"mirrored synthetic table {table_id} for update-commit scenario")


def build_catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=PG_URL,
        pg_username=PG_USER,
        pg_password=PG_PASS,
        namespace="default",
        object_store_options=S3_OPTIONS,
    )


def discard_count() -> int:
    return int(psql("select count(*) from discard_compressed_file_info;") or "0")


def read_log(name: str) -> str:
    path = ARTIFACT_DIR / f"{name}.log"
    return path.read_text(errors="ignore") if path.exists() else ""


IVM_READY_LINE = "IVM compaction discovery views are ready"
IVM_UNAVAILABLE_LINE = "IVM compaction discovery unavailable"
IVM_VIEW_TABLES = (
    "compaction_heads",
    "compaction_refs",
    "compaction_ops_raw",
    "compaction_bad_refs",
    "compaction_refs_keys",
    "compaction_bad_keys",
    "compaction_ready",
    "compaction_joined",
    "compaction_del_max",
    "compaction_lookup",
    "compaction_active",
)


def wait_ivm_discovery_ready(maintenance, timeout: float = 120.0) -> None:
    """IVM discovery must come up ready; the silent SQL fallback is a failure."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if maintenance.poll() is not None:
            fail(f"maintenance exited with {maintenance.returncode}")
        text = read_log("maintenance")
        if IVM_UNAVAILABLE_LINE in text:
            fail("IVM compaction discovery fell back to the SQL scan")
        if IVM_READY_LINE in text:
            log("IVM compaction discovery views are ready")
            return
        time.sleep(0.5)
    fail(f"maintenance log never reported IVM readiness within {timeout}s")


def assert_ivm_views_registered() -> None:
    names = ", ".join(f"'{name}'" for name in IVM_VIEW_TABLES)
    tables = int(
        psql(
            "select count(*) from table_info "
            "where table_namespace = 'lakesoul_meta' "
            f"and table_name in ({names});"
        )
    )
    if tables != len(IVM_VIEW_TABLES):
        fail(
            f"expected {len(IVM_VIEW_TABLES)} compaction_* view tables, found {tables}"
        )
    views = int(
        psql(
            "select count(*) from ivm.views v "
            "join table_info t on t.table_id = v.view_id "
            "where t.table_namespace = 'lakesoul_meta' "
            f"and t.table_name in ({names});"
        )
    )
    if views < len(IVM_VIEW_TABLES):
        fail(
            f"expected at least {len(IVM_VIEW_TABLES)} registered IVM views, found {views}"
        )
    log(f"IVM discovery views registered: {views}")


CLEAN_READY_LINE = "IVM cleanup discovery views are ready"
CLEAN_UNAVAILABLE_LINE = "IVM cleanup discovery unavailable"
CLEAN_VIEW_TABLES = (
    "clean_versions",
    "clean_oldest",
    "clean_latest",
    "clean_replaced",
    "clean_unknown",
)


def wait_clean_discovery_ready(maintenance, timeout: float = 120.0) -> None:
    """Cleanup discovery must also come up on the IVM path, not fall back."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if maintenance.poll() is not None:
            fail(f"maintenance exited with {maintenance.returncode}")
        text = read_log("maintenance")
        if CLEAN_UNAVAILABLE_LINE in text:
            fail("IVM cleanup discovery fell back to the mirror SQL scan")
        if CLEAN_READY_LINE in text:
            log("IVM cleanup discovery views are ready")
            return
        time.sleep(0.5)
    fail(f"maintenance log never reported cleanup IVM readiness within {timeout}s")


def assert_clean_views_registered() -> None:
    names = ", ".join(f"'{name}'" for name in CLEAN_VIEW_TABLES)
    tables = int(
        psql(
            "select count(*) from table_info "
            "where table_namespace = 'lakesoul_meta' "
            f"and table_name in ({names});"
        )
    )
    if tables != len(CLEAN_VIEW_TABLES):
        fail(f"expected {len(CLEAN_VIEW_TABLES)} clean_* view tables, found {tables}")
    log(f"IVM cleanup discovery views registered: {tables}")


def s3_store():
    from pyarrow import fs

    scheme = "http" if ENDPOINT.startswith("http://") else "https"
    return fs.S3FileSystem(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        endpoint_override=ENDPOINT,
        scheme=scheme,
    )


def s3_exists(store, uri: str) -> bool:
    from pyarrow import fs

    key = uri.removeprefix("s3://")
    return store.get_file_info(key).type != fs.FileType.NotFound


def fail(message: str) -> None:
    print(f"[rust-compaction-clean-e2e] FAIL: {message}", file=sys.stderr, flush=True)
    for name in ("worker", "maintenance"):
        text = read_log(name)
        if text:
            print(f"--- {name}.log (last 80 lines) ---", file=sys.stderr)
            print("\n".join(text.splitlines()[-80:]), file=sys.stderr)
    try:
        print(
            "discard rows:",
            psql("select count(*) from discard_compressed_file_info;"),
            file=sys.stderr,
        )
    except Exception as error:  # noqa: BLE001
        print(f"discard query failed: {error}", file=sys.stderr)
    raise SystemExit(1)


def scenario_protected_discard(catalog, mirror, *, use_tag):
    protection = "tag" if use_tag else "retained_snapshot"
    name = f"e2e_{protection}_{RUN_ID}"
    base = f"{WAREHOUSE}/{name}"
    table = catalog.create_table(
        name,
        path=base,
        schema=DEMO_SCHEMA,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
    )
    tag_created = False
    store = s3_store()
    try:
        write_rows(table, [{"id": 0, "value": "original", "ts": 0}])
        original = scenarios._data_files(scenarios._list_files(base))
        assert len(original) == 1, f"expected one original data file, got {original}"
        key = next(iter(original))
        target = f"s3://{key}"
        partition = f"table_id='{table.id}' and partition_desc='-5'"
        version = int(
            psql(f"select max(version) from partition_info where {partition}")
        )
        original_version = f"{partition} and version={version}"
        pg_now_ms = "(extract(epoch from clock_timestamp()) * 1000)::bigint"
        if use_tag:
            catalog.create_tag(name, "keep-me")
            tag_created = True
        else:
            # Keep this actual snapshot inside retention throughout compaction.
            # Move its test timestamp past the cutoff explicitly at release.
            psql(
                f"update partition_info set timestamp={pg_now_ms}+{(TIMEOUT + 60) * 4000} "
                f"where {original_version}"
            )

        for batch in range(ROUNDS):
            write_rows(
                table,
                [
                    {"id": 1 + batch * BATCH_ROWS + offset, "value": "new", "ts": batch}
                    for offset in range(BATCH_ROWS)
                ],
            )
        appended = scenarios._data_files(scenarios._list_files(base)) - original
        seed_mirror(catalog, mirror, name)
        scenarios._wait_for(
            lambda: bool(appended - scenarios._list_files(base)),
            f"{protection}: compaction and cleanup of other inputs",
            seconds=TIMEOUT,
        )
        head = int(psql(f"select max(version) from partition_info where {partition}"))
        assert head > version
        latest_refs = psql(f"""
            select count(*) from partition_info p join data_commit_info d
              on (d.table_id,d.partition_desc)=(p.table_id,p.partition_desc)
             and d.commit_id=any(p.snapshot)
            cross join lateral unnest(d.file_ops) f
            where p.table_id='{table.id}' and p.partition_desc='-5' and p.version={head}
              and f.file_op='add' and replace(f.path,'s3a://','s3://')='{target}'
        """)
        assert latest_refs == "0", f"latest snapshot still references {target}"
        # Age other historical references beyond discard retention (1s), but
        # keep the versions inside history retention (24h).
        keep = "" if use_tag else f" and version<>{version}"
        psql(
            f"update partition_info set timestamp={pg_now_ms}-60000 "
            f"where {partition} and version<{head}{keep}"
        )

        control = f"{base}/control-{RUN_ID}.parquet"
        store.copy_file(key, scenarios._s3_path(control))
        psql(f"""
            insert into discard_compressed_file_info
              (file_path,table_path,partition_desc,timestamp,t_date) values
              ('{target}','{base}','-5',1,current_date),
              ('{control}','{base}','-5',2,current_date)
            on conflict (file_path) do update set timestamp=excluded.timestamp
        """)

        def deleted_and_acknowledged(path):
            return (
                not s3_exists(store, path)
                and psql(
                    f"select count(*) from discard_compressed_file_info where file_path='{path}'"
                )
                == "0"
            )

        scenarios._wait_for(
            lambda: deleted_and_acknowledged(control),
            f"{protection}: deletion of unprotected control",
            seconds=TIMEOUT,
        )
        assert s3_exists(store, target), f"{protection} failed to protect {target}"
        assert (
            psql(
                f"select count(*) from discard_compressed_file_info "
                f"where file_path='{target}'"
            )
            == "1"
        ), f"premature ack of {target}"
        if use_tag:
            ids = (
                table.scan()
                .options(tag="keep-me")
                .to_arrow_table()
                .column("id")
                .to_pylist()
            )
            assert ids == [0], f"tag resolved to unexpected data: {ids}"
            tag_info = next(t for t in catalog.list_tags(name) if t.tag == "keep-me")
            assert catalog.drop_tag(name, "keep-me")
            tag_created = False
            # A tag only names a snapshot. The snapshot still pins the file, so
            # the cleaner must keep it until the snapshot itself is dropped.
            ticks = read_log("maintenance").count("cleanup tick finished")
            scenarios._wait_for(
                lambda: read_log("maintenance").count("cleanup tick finished") > ticks,
                f"{protection}: cleaner tick after drop_tag",
                seconds=TIMEOUT,
            )
            assert s3_exists(store, target), (
                "drop_tag released the file before drop_snapshot"
            )
            assert (
                psql(
                    f"select count(*) from discard_compressed_file_info "
                    f"where file_path='{target}'"
                )
                == "1"
            ), "drop_tag acked the file"
            assert catalog.drop_snapshot(name, tag_info.snapshot_id)
        else:
            psql(
                f"update partition_info set timestamp={pg_now_ms}-60000 where {original_version}"
            )
        scenarios._wait_for(
            lambda: deleted_and_acknowledged(target),
            f"{protection}: cleanup after release of {target}",
            seconds=TIMEOUT,
        )
    finally:
        if tag_created:
            catalog.drop_tag(name, "keep-me")
        catalog.drop_table(name, if_exists=True)


def scenario_blob(catalog, mirror, file_format):
    suffix = ".parquet" if file_format == "parquet" else ".vortex"

    def check_rust_blob(table, name, base, before):
        original = scenarios._data_files(before)
        packs = {path for path in before if path.endswith(".blob")}
        assert original and all(path.endswith(suffix) for path in original)
        assert packs
        assert all(f"{path}.blobref" in before for path in original)
        seed_mirror(catalog, mirror, name)
        scenarios._wait_for(
            lambda: (
                int(
                    psql(
                        f"select count(*) from partition_info where table_id='{table.id}' "
                        "and commit_op='CompactionCommit'"
                    )
                )
                > 0
            ),
            "Rust coordinator to publish blob compaction",
            seconds=TIMEOUT,
        )

        # The fixture has one partition and no concurrent appends. Its published
        # compaction commit lists the complete replacement snapshot.
        published = psql(
            "select f.path from (select snapshot, table_id, partition_desc "
            "from partition_info where table_id = "
            f"'{table.id}' and commit_op = 'CompactionCommit' "
            "order by version desc limit 1) p "
            "join data_commit_info d on d.table_id = p.table_id "
            "and d.partition_desc = p.partition_desc and d.commit_id = any(p.snapshot) "
            "cross join lateral unnest(d.file_ops) f where f.file_op = 'add'"
        )
        active = {scenarios._s3_path(path) for path in published.splitlines()}
        replaced = original - active
        outputs = active - original
        assert outputs and replaced, (
            f"expected a rewrite: active={active}, original={original}"
        )

        assert all(path.endswith(suffix) for path in outputs), outputs

        def retired_pairs_removed():
            current = scenarios._list_files(base)
            return all(
                path not in current and f"{path}.blobref" not in current
                for path in replaced
            )

        scenarios._wait_for(
            retired_pairs_removed,
            "cleaner to remove every replaced blob file and its sidecar",
            seconds=TIMEOUT,
        )
        current = scenarios._list_files(base)
        assert active <= current
        assert {path for path in current if path.endswith(".blob")} == packs
        fs = scenarios._s3()
        for path in outputs:
            refs = scenarios.read_blobref(f"s3://{path}", filesystem=fs)
            assert (
                refs is not None and {scenarios._s3_path(ref) for ref in refs} == packs
            )

    scenarios.scenario_blob(
        catalog,
        warehouse=WAREHOUSE,
        rust_blob_check=check_rust_blob,
        file_format=file_format,
    )


def scenario_mirror_lag_compaction(catalog, mirror, maintenance) -> dict:
    """Compaction must accept append-only lag between the mirror and source.

    The mirror is seeded at version V, then the source gets one more append
    without updating the static mirror.  The old pre-check required the mirror
    version to equal the source head and reported ``stale`` before any worker
    started.  The publication path can carry the appended commit, so the fixed
    coordinator must publish and keep the appended rows readable.
    """
    name = f"e2e_mirror_lag_{RUN_ID}"
    base = f"{WAREHOUSE}/{name}"
    catalog.drop_table(name, namespace="default", if_exists=True)
    table = catalog.create_table(
        name,
        path=base,
        schema=DEMO_SCHEMA,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
    )
    try:
        for round_index in range(MIRROR_LAG_INITIAL_ROUNDS):
            start = round_index * BATCH_ROWS
            write_rows(
                table,
                [
                    {"id": row_id, "value": f"init-{round_index}", "ts": round_index}
                    for row_id in range(start, start + BATCH_ROWS)
                ],
            )
        initial_files = scenarios._data_files(scenarios._list_files(base))
        assert initial_files, "expected initial data files"
        initial_version = int(
            psql(f"select max(version) from partition_info where table_id='{table.id}'")
        )
        log(f"[mirror-lag] source is at version {initial_version}")

        # Freeze the coordinator while the mirror is seeded and the source
        # advances; otherwise a tick can compact the pre-append version and the
        # scenario would not exercise the lag.
        pause_process(maintenance, "maintenance")
        try:
            seed_mirror(catalog, mirror, name)
            initial_snapshot = json.loads(
                psql(
                    f"select array_to_json(snapshot) from partition_info "
                    f"where table_id='{table.id}' and version={initial_version}"
                )
            )
            append_rounds = 2
            for offset in range(append_rounds):
                round_index = MIRROR_LAG_INITIAL_ROUNDS + offset
                start = round_index * BATCH_ROWS
                write_rows(
                    table,
                    [
                        {
                            "id": row_id,
                            "value": f"appended-{offset}",
                            "ts": round_index,
                        }
                        for row_id in range(start, start + BATCH_ROWS)
                    ],
                )
            append_version = int(
                psql(
                    f"select max(version) from partition_info "
                    f"where table_id='{table.id}'"
                )
            )
            assert append_version > initial_version, (
                f"append did not advance the source: {initial_version} -> "
                f"{append_version}"
            )
            append_snapshot = json.loads(
                psql(
                    f"select array_to_json(snapshot) from partition_info "
                    f"where table_id='{table.id}' and version={append_version}"
                )
            )
            assert append_snapshot[: len(initial_snapshot)] == initial_snapshot, (
                "append did not preserve the initial snapshot prefix"
            )
            carried_commits = append_snapshot[len(initial_snapshot) :]
            assert len(carried_commits) >= append_rounds, (
                f"expected at least {append_rounds} carried commits, "
                f"got {carried_commits}"
            )
            append_paths: set[str] = set()
            for commit_id in carried_commits:
                append_paths.update(
                    scenarios._s3_path(path)
                    for path in psql(
                        "select f.path from data_commit_info d "
                        "cross join lateral unnest(d.file_ops) f "
                        f"where d.table_id='{table.id}' "
                        f"and d.commit_id='{commit_id}' and f.file_op='add'"
                    ).splitlines()
                    if path
                )
            assert append_paths, "expected the append to produce data files"
            log(
                f"[mirror-lag] mirror stays at {initial_version}, source is at "
                f"{append_version} ({len(carried_commits)} carried commits)"
            )
        finally:
            resume_process(maintenance, "maintenance")

        def published_head() -> dict | None:
            row = psql(
                f"select version, array_to_json(snapshot) from partition_info "
                f"where table_id='{table.id}' and commit_op='CompactionCommit' "
                "order by version desc limit 1"
            )
            if not row:
                return None
            version, snapshot = row.split("|", 1)
            snapshot = json.loads(snapshot)
            if not set(carried_commits) <= set(snapshot):
                return None
            return {"version": int(version), "snapshot": snapshot}

        scenarios._wait_for(
            lambda: published_head() is not None,
            "[mirror-lag] compaction to publish and carry the appended commits",
            seconds=TIMEOUT,
        )
        head = published_head()
        assert head is not None
        assert head["version"] > append_version
        assert head["snapshot"][0] not in carried_commits, (
            "the compaction output commit must lead the published snapshot"
        )
        assert head["snapshot"][1:] == carried_commits, (
            "published snapshot must be [compaction output] + carried commits "
            f"in order: {head['snapshot']} vs {carried_commits}"
        )

        store = s3_store()
        for path in append_paths:
            assert s3_exists(store, f"s3://{path}"), (
                f"appended file disappeared: {path}"
            )
        expected_rows = (MIRROR_LAG_INITIAL_ROUNDS + append_rounds) * BATCH_ROWS
        rows = table.scan().to_arrow_table()
        assert rows.num_rows == expected_rows, (
            f"expected {expected_rows} rows, got {rows.num_rows}"
        )
        ids = sorted(rows.column("id").to_pylist())
        assert ids == list(range(expected_rows)), "compaction changed the appended rows"
        log(
            f"[mirror-lag] published v{head['version']} with "
            f"{len(head['snapshot'])} commits; {rows.num_rows} rows readable"
        )
        return {
            "name": name,
            "table": table,
            "base": base,
            "mirror": mirror,
            "initial_files": initial_files,
            "carried_commits": carried_commits,
            "append_paths": append_paths,
            "append_rounds": append_rounds,
            "append_version": append_version,
            "head_version": head["version"],
            "head_snapshot": head["snapshot"],
        }
    except BaseException:
        catalog.drop_table(name, namespace="default", if_exists=True)
        raise


def scenario_clean_anchor_with_appends(catalog, ctx: dict) -> None:
    """History cleanup must anchor on a replacement with carried appends.

    Under continuous writes the compaction publication carries concurrent
    appends, so its snapshot has more than one commit.  The old cleaner only
    accepted ``snapshot.len() == 1`` and skipped history forever.  Age every
    version before the multi-commit anchor and verify the cleaner retires them
    while keeping the carried append commit and its file.
    """
    table = ctx["table"]
    base = ctx["base"]
    mirror = ctx["mirror"]
    head_version = ctx["head_version"]
    head_snapshot = ctx["head_snapshot"]
    carried_commits = ctx["carried_commits"]
    append_rounds = ctx["append_rounds"]
    assert len(head_snapshot) >= 2
    compaction_commit = head_snapshot[0]
    pg_now_ms = "(extract(epoch from clock_timestamp()) * 1000)::bigint"

    # The mirror is frozen at the lag version from the previous
    # scenario; catch it up to the published head first (what the
    # sync loop would land), then age on both sides.
    seed_mirror(catalog, mirror, ctx["name"])

    # Age every version before the anchor beyond the 24h history window.  The
    # carried append has no partition row of its own in the anchor snapshot;
    # deleting its version row must not delete its commit or files.
    psql(
        f"update partition_info set timestamp={pg_now_ms}-172800000 "
        f"where table_id='{table.id}' and version<{head_version}"
    )
    aged_ms = int(time.time() * 1000) - 172_800_000
    mirror_rows = (
        catalog.table("partition_info", namespace="lakesoul_meta")
        .scan()
        .to_arrow_table()
        .to_pylist()
    )
    write_rows(
        mirror["partition_info"],
        [
            {**row, "timestamp": aged_ms, "rowKinds": "insert"}
            for row in mirror_rows
            if row["table_id"] == table.id and row["version"] < head_version
        ],
    )

    def old_versions_gone() -> bool:
        return (
            psql(
                f"select count(*) from partition_info "
                f"where table_id='{table.id}' and version<{head_version}"
            )
            == "0"
        )

    scenarios._wait_for(
        old_versions_gone,
        "[clean-anchor] cleaner to retire versions before the multi-commit anchor",
        seconds=TIMEOUT,
    )

    head_after = psql(
        f"select array_to_json(snapshot) from partition_info "
        f"where table_id='{table.id}' and version={head_version}"
    )
    assert json.loads(head_after) == head_snapshot, "anchor snapshot changed"
    for commit_id in carried_commits:
        assert (
            psql(
                f"select count(*) from data_commit_info "
                f"where table_id='{table.id}' and commit_id='{commit_id}'"
            )
            == "1"
        ), f"cleaner deleted the carried append commit {commit_id}"
    assert (
        psql(
            f"select count(*) from data_commit_info where table_id='{table.id}' "
            f"and commit_id='{compaction_commit}'"
        )
        == "1"
    ), "cleaner deleted the compaction output commit"
    assert (
        psql(
            "select count(*) from data_commit_info d "
            f"where d.table_id='{table.id}' "
            "and d.commit_id not in (select unnest(snapshot) from partition_info "
            f"where table_id='{table.id}' and version={head_version})"
        )
        == "0"
    ), "old commits survived the history cleanup"

    head_files = {
        scenarios._s3_path(path)
        for path in psql(
            "select f.path from data_commit_info d "
            "cross join lateral unnest(d.file_ops) f "
            f"where d.table_id='{table.id}' "
            "and d.commit_id in (select unnest(snapshot) from partition_info "
            f"where table_id='{table.id}' and version={head_version}) "
            "and f.file_op='add'"
        ).splitlines()
        if path
    }
    assert ctx["append_paths"] <= head_files, (
        "the carried append files are missing from the head snapshot"
    )
    replaced = ctx["initial_files"] - head_files
    assert replaced, "expected the compaction to replace initial files"
    log(f"[clean-anchor] head keeps {len(head_files)} files, retires {len(replaced)}")

    def replaced_files_gone() -> bool:
        current = scenarios._list_files(base)
        return all(path not in current for path in replaced)

    scenarios._wait_for(
        replaced_files_gone,
        "[clean-anchor] discard queue to delete the retired history files",
        seconds=TIMEOUT,
    )
    current = scenarios._list_files(base)
    assert head_files <= current, (
        f"active files disappeared after cleanup: {head_files - current}"
    )
    for path in ctx["append_paths"]:
        assert path in current, f"carried append file was deleted: {path}"

    expected_rows = (MIRROR_LAG_INITIAL_ROUNDS + append_rounds) * BATCH_ROWS
    rows = table.scan().to_arrow_table()
    assert rows.num_rows == expected_rows, (
        f"expected {expected_rows} rows after history cleanup, got {rows.num_rows}"
    )
    ids = sorted(rows.column("id").to_pylist())
    assert ids == list(range(expected_rows)), "history cleanup changed the table"
    log(
        f"[clean-anchor] retired {len(replaced)} files and kept "
        f"{len(carried_commits)} carried append commits"
    )


def run() -> None:
    os.environ.setdefault("LAKESOUL_PG_URL", PG_URL)
    os.environ.setdefault("LAKESOUL_PG_USERNAME", PG_USER)
    os.environ.setdefault("LAKESOUL_PG_PASSWORD", PG_PASS)
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)

    # The mirror namespace must exist before the Python catalog creates tables
    # in it. The metadata schema itself is initialized by the workflow.
    psql(
        "insert into namespace(namespace, properties, comment) "
        "values ('lakesoul_meta', '{}', '') "
        "on conflict (namespace) do nothing;"
    )

    catalog = build_catalog()

    log(f"creating demo table under s3://{BUCKET}/{PREFIX}")
    catalog.drop_table("clean_demo", namespace="default", if_exists=True)
    demo = catalog.create_table(
        "clean_demo",
        path=f"s3://{BUCKET}/{PREFIX}/default/clean_demo",
        schema=DEMO_SCHEMA,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
    )
    table_id = demo.id
    base = 0
    for round_index in range(ROUNDS):
        ids = list(range(base, base + BATCH_ROWS))
        demo.write_arrow(
            pa.table(
                {
                    "id": pa.array(ids, pa.int64()),
                    "value": pa.array([f"v{round_index}"] * len(ids)),
                    "ts": pa.array([int(time.time() * 1000)] * len(ids), pa.int64()),
                },
                schema=demo.schema,
            ),
            format="parquet",
        )
        base += BATCH_ROWS
    log(f"wrote {ROUNDS} batches ({ROUNDS * BATCH_ROWS} rows)")

    # Some older Python builds staged commits with committed=false. The test
    # targets the Rust chain, so normalize the flag before mirroring; a current
    # build already writes true and this update is a no-op.
    psql(
        "update data_commit_info set committed = true "
        f"where table_id = '{table_id}' and committed is not true;"
    )

    mirror = create_mirror_tables(catalog)
    seed_mirror(catalog, mirror, "clean_demo")

    # Let the append versions age past the 1s discard retention so the cleaner
    # cannot protect the retired files through a retained snapshot.
    time.sleep(2)

    before = scenarios._data_files(
        scenarios._list_files(f"s3://{BUCKET}/{PREFIX}/default/clean_demo")
    )

    worker = maintenance = None
    worker_log = maintenance_log = None
    try:
        worker, worker_log = start_process(
            [
                WORKER_BIN,
                "worker",
                "--bind",
                "127.0.0.1",
                "--port",
                str(WORKER_PORT),
                "--metrics-addr",
                f"127.0.0.1:{WORKER_METRICS_PORT}",
                "--worker-threads",
                "2",
                "--warehouse-prefix",
                WAREHOUSE,
                "--endpoint",
                ENDPOINT,
                "--s3-bucket",
                BUCKET,
                "--s3-access-key",
                ACCESS_KEY,
                "--s3-secret-key",
                SECRET_KEY,
            ],
            "worker",
        )
        wait_port("127.0.0.1", WORKER_PORT, process=worker, log_name="worker")

        maintenance, maintenance_log = start_process(
            [
                MAINTENANCE_BIN,
                "background_maintenance",
                "--discovery",
                "static",
                "--distributed-workers",
                f"http://127.0.0.1:{WORKER_PORT}",
                "--compaction-period-seconds",
                "2",
                "--clean-period-seconds",
                "2",
                "--history-retention-seconds",
                "86400",
                "--discard-retention-seconds",
                "1",
                "--mirror-namespace",
                "lakesoul_meta",
                "--compaction-discovery",
                "ivm",
                "--warehouse-prefix",
                WAREHOUSE,
                "--endpoint",
                ENDPOINT,
                "--s3-bucket",
                BUCKET,
                "--s3-access-key",
                ACCESS_KEY,
                "--s3-secret-key",
                SECRET_KEY,
            ],
            "maintenance",
        )
        wait_ivm_discovery_ready(maintenance)
        assert_ivm_views_registered()
        wait_clean_discovery_ready(maintenance)
        assert_clean_views_registered()

        deadline = time.time() + TIMEOUT
        compactions = 0
        while time.time() < deadline:
            if worker.poll() is not None:
                fail(f"worker exited with {worker.returncode}")
            if maintenance.poll() is not None:
                fail(f"maintenance exited with {maintenance.returncode}")
            compactions = int(
                psql(
                    "select count(*) from partition_info "
                    f"where table_id = '{table_id}' and "
                    "commit_op = 'CompactionCommit';"
                )
            )
            if compactions:
                break
            time.sleep(1)
        if not compactions:
            fail("compaction did not publish in time")

        published = psql(
            "select f.path from (select snapshot, table_id, partition_desc "
            "from partition_info where table_id = "
            f"'{table_id}' and commit_op = 'CompactionCommit' "
            "order by version desc limit 1) p "
            "join data_commit_info d on d.table_id = p.table_id "
            "and d.partition_desc = p.partition_desc and d.commit_id = any(p.snapshot) "
            "cross join lateral unnest(d.file_ops) f where f.file_op = 'add'"
        )
        active = {scenarios._s3_path(path) for path in published.splitlines() if path}
        retired = before - active
        if not retired:
            fail("compaction did not retire any files")
        log(f"compaction retired {len(retired)} files")

        store = s3_store()
        deadline = time.time() + TIMEOUT
        leftovers = sorted(retired)
        while time.time() < deadline:
            if maintenance.poll() is not None:
                fail(f"maintenance exited with {maintenance.returncode}")
            leftovers = [
                path
                for path in retired
                if s3_exists(store, path) or s3_exists(store, f"{path}.blobref")
            ]
            if not leftovers:
                break
            time.sleep(1)
        if leftovers:
            fail(f"{len(leftovers)} retired objects still exist: {leftovers[:3]}")

        deadline = time.time() + TIMEOUT
        while time.time() < deadline:
            if maintenance.poll() is not None:
                fail(f"maintenance exited with {maintenance.returncode}")
            if discard_count() == 0:
                break
            time.sleep(1)
        if discard_count() != 0:
            fail("clean did not acknowledge the discard rows in time")
        if "discard delete failed" in read_log("maintenance"):
            fail("maintenance reported a discard delete failure")

        rows = catalog.table("clean_demo", namespace="default").scan().to_arrow_table()
        if rows.num_rows != ROUNDS * BATCH_ROWS:
            fail(f"demo table has {rows.num_rows} rows, expected {ROUNDS * BATCH_ROWS}")
        ids = sorted(rows.column("id").to_pylist())
        if ids != list(range(ROUNDS * BATCH_ROWS)):
            fail("compaction changed the set or multiplicity of primary keys")
        compactions = int(
            psql(
                "select count(*) from partition_info "
                f"where table_id = '{table_id}' and commit_op = 'CompactionCommit';"
            )
        )
        if compactions == 0:
            fail("no CompactionCommit was published")
        log(
            f"[normal] {len(retired)} files deleted, {rows.num_rows} rows readable, "
            f"{compactions} compaction commit(s)"
        )
        scenario_protected_discard(catalog, mirror, use_tag=True)
        scenario_protected_discard(catalog, mirror, use_tag=False)
        # Age the old version beyond the cleaner's 24-hour history window.
        # The scenario writes source PG directly; mirror_seed replicates
        # the same rows so mirror-based cleanup discovery can see them.
        scenarios.scenario_update_commit(
            execute_sql=psql,
            warehouse=WAREHOUSE,
            wait_for_broadcast=False,
            history_age_ms=2 * 86_400_000,
            mirror_seed=lambda spec: seed_synthetic_mirror(mirror, spec),
        )
        for file_format in ("parquet", "vortex", "vortex-compact"):
            scenario_blob(catalog, mirror, file_format)
        mirror_lag = scenario_mirror_lag_compaction(catalog, mirror, maintenance)
        try:
            scenario_clean_anchor_with_appends(catalog, mirror_lag)
        finally:
            catalog.drop_table(mirror_lag["name"], namespace="default", if_exists=True)
        log(
            "PASS: normal, tag, retained snapshot, update_commit, blob, "
            "mirror-lag and clean-anchor scenarios"
        )
    finally:
        stop_process(maintenance)
        stop_process(worker)
        for handle in (maintenance_log, worker_log):
            if handle is not None:
                handle.close()


def main() -> None:
    try:
        run()
    except SystemExit:
        raise
    except Exception as error:  # noqa: BLE001
        import traceback

        traceback.print_exc()
        fail(str(error))


if __name__ == "__main__":
    main()
