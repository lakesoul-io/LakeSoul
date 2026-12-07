#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""End-to-end test for the Rust compaction -> discard -> clean chain.

The test builds a scratch table and a self-contained metadata mirror in the
metadata database, runs ``lakesoul worker`` and ``lakesoul-compaction`` until
the table is compacted, then runs ``lakesoul-clean`` and checks that the files
retired by compaction are deleted while the table still reads.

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
COMPACTION_BIN = os.environ.get(
    "LAKESOUL_COMPACTION_BIN",
    str(ROOT / "rust/target/test-fast/lakesoul-compaction"),
)
CLEAN_BIN = os.environ.get(
    "LAKESOUL_CLEAN_BIN", str(ROOT / "rust/target/test-fast/lakesoul-clean")
)

ARTIFACT_DIR = Path(
    os.environ.get("E2E_ARTIFACT_DIR", "/tmp/rust-compaction-clean-e2e")
)
ROUNDS = int(os.environ.get("E2E_ROUNDS", "12"))
BATCH_ROWS = 100
WORKER_PORT = int(os.environ.get("E2E_WORKER_PORT", "50151"))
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


def wait_port(host: str, port: int, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"port {host}:{port} did not open")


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
    for name in ("worker", "compaction", "clean"):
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
            ticks = read_log("clean").count("cleanup tick finished")
            scenarios._wait_for(
                lambda: read_log("clean").count("cleanup tick finished") > ticks,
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


def scenario_blob(catalog, mirror):
    def check_rust_blob(table, name, base, before):
        original = scenarios._data_files(before)
        packs = {path for path in before if path.endswith(".blob")}
        assert original and packs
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
        catalog, warehouse=WAREHOUSE, rust_blob_check=check_rust_blob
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

    worker = compaction = clean = None
    worker_log = compaction_log = clean_log = None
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
        wait_port("127.0.0.1", WORKER_PORT)

        compaction, compaction_log = start_process(
            [
                COMPACTION_BIN,
                "--discovery",
                "static",
                "--distributed-workers",
                f"http://127.0.0.1:{WORKER_PORT}",
                "--period-seconds",
                "2",
                "--mirror-namespace",
                "lakesoul_meta",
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
            "compaction",
        )

        deadline = time.time() + TIMEOUT
        retired: list[str] = []
        while time.time() < deadline:
            if worker.poll() is not None:
                fail(f"worker exited with {worker.returncode}")
            if compaction.poll() is not None:
                fail(f"compaction exited with {compaction.returncode}")
            count = discard_count()
            if count:
                retired = [
                    line
                    for line in psql(
                        "select file_path from discard_compressed_file_info "
                        "order by file_path;"
                    ).splitlines()
                    if line
                ]
                break
            time.sleep(1)
        if not retired:
            fail("compaction did not enqueue any discard rows in time")
        log(f"compaction retired {len(retired)} files")

        clean, clean_log = start_process(
            [
                CLEAN_BIN,
                "--period-seconds",
                "2",
                "--history-retention-seconds",
                "86400",
                "--discard-retention-seconds",
                "1",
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
            "clean",
        )

        deadline = time.time() + TIMEOUT
        while time.time() < deadline:
            if clean.poll() is not None:
                fail(f"clean exited with {clean.returncode}")
            if discard_count() == 0:
                break
            time.sleep(1)
        if discard_count() != 0:
            fail("clean did not acknowledge the discard rows in time")
        if "discard delete failed" in read_log("clean"):
            fail("clean reported a discard delete failure")

        store = s3_store()
        leftovers = [
            path
            for path in retired
            if s3_exists(store, path) or s3_exists(store, f"{path}.blobref")
        ]
        if leftovers:
            fail(f"{len(leftovers)} retired objects still exist: {leftovers[:3]}")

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
        # Source-PG discovery reads both versions directly; no Flink broadcast.
        scenarios.scenario_update_commit(
            execute_sql=psql,
            warehouse=WAREHOUSE,
            wait_for_broadcast=False,
            history_age_ms=2 * 86_400_000,
        )
        scenario_blob(catalog, mirror)
        log(
            "PASS: normal, tag, retained snapshot, update_commit and blob cleanup scenarios"
        )
    finally:
        stop_process(clean)
        stop_process(compaction)
        stop_process(worker)
        for handle in (clean_log, compaction_log, worker_log):
            if handle is not None:
                handle.close()


def main() -> None:
    try:
        run()
    except SystemExit:
        raise
    except Exception as error:  # noqa: BLE001
        fail(str(error))


if __name__ == "__main__":
    main()
