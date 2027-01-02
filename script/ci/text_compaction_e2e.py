#!/usr/bin/env python3
"""Focused process-level e2e: LakeSoul data compaction/cleanup + unified text maintenance.

Uses the existing production roles:
  * `lakesoul background_maintenance` (compaction coordinator + cleanup) with
    the existing distributed worker (`lakesoul worker`);
  * the unified `lakesoul index_maintenance` (text + vector in one process)
    in `--once` mode.
No benchmark-only compaction hook and no new maintenance worker is used.

The companion :mod:`unified_index_maintenance_concurrent_e2e` scenario is the CI
regression for the r37 connection lifecycle fix.  Run either from the
repository root with the Python package on ``PYTHONPATH``::

    PYTHONPATH="$PWD/python/src" python/.venv/bin/python \
        script/ci/text_compaction_e2e.py [all|noncdc|cdc]

Environment (all optional; the shared ``rust_compaction_clean_e2e`` helper
supplies CI/local defaults):

* ``LAKESOUL_PG_URL`` / ``LAKESOUL_PG_USERNAME`` / ``LAKESOUL_PG_PASSWORD`` --
  metadata database (use a dedicated database for these scenarios).
* ``RUSTFS_ENDPOINT`` / ``RUSTFS_ACCESS_KEY`` / ``RUSTFS_SECRET_KEY`` and
  ``LAKESOUL_TEST_S3_BUCKET`` -- S3-compatible store and bucket.
* ``E2E_S3_PREFIX`` -- object prefix root (default ``text-compaction-e2e``).
* ``E2E_ARTIFACT_DIR`` -- logs (``unified.log``, ``worker.log``,
  ``maintenance.log``).
* ``E2E_RESET_META=1`` -- run ``script/meta_cleanup.sql`` and clear the
  maintenance queues first (used by CI where one metadata DB is shared).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNDIR = Path(os.environ.get("E2E_ARTIFACT_DIR", "/tmp/ls_text_compaction_e2e"))
RUNDIR.mkdir(parents=True, exist_ok=True)

# Defaults for PostgreSQL and the S3-compatible store (including credentials)
# come from the shared CI helper, which reads LAKESOUL_PG_* and RUSTFS_*.
# That keeps the same script usable in CI (RustFS) and against a local MinIO
# without hardcoding a checkout path or credentials here.
os.environ.setdefault("RUST_LOG", "info")
# Do not exercise the PK/vector disk cache in the maintenance e2e.
os.environ["LAKESOUL_CACHE"] = "0"
os.environ["LAKESOUL_TEXT_SEARCH_PROFILE"] = "1"

sys.path.insert(0, str(ROOT / "script/ci"))
import pyarrow as pa  # noqa: E402
import rust_compaction_clean_e2e as rc  # noqa: E402
from lakesoul import LakeSoulCatalog  # noqa: E402

# SQL session needs the bucket bound in object-store options to register S3.
rc.S3_OPTIONS = {
    **rc.S3_OPTIONS,
    "fs.s3a.bucket": rc.BUCKET,
    "fs.s3a.region": os.environ.get("LAKESOUL_TEST_S3_REGION", "us-east-1"),
}

RUN_ID = uuid.uuid4().hex[:12]
PREFIX_ROOT = os.environ.get("E2E_S3_PREFIX", "text-compaction-e2e").strip("/")
rc.PREFIX = f"{PREFIX_ROOT}/{RUN_ID}"
rc.WAREHOUSE = f"s3://{rc.BUCKET}/{rc.PREFIX}/warehouse"
rc.ARTIFACT_DIR = RUNDIR
rc.ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)

THREADS = 0


def log(msg: str) -> None:
    print(f"[text-compaction-e2e] {msg}", flush=True)


def fail(msg: str) -> None:
    print(f"[text-compaction-e2e] FAIL: {msg}", file=sys.stderr, flush=True)
    for name in ("unified", "worker", "maintenance"):
        path = RUNDIR / f"{name}.log"
        if path.exists():
            text = path.read_text(errors="ignore")
            print(f"--- {name}.log (last 100 lines) ---", file=sys.stderr)
            print("\n".join(text.splitlines()[-100:]), file=sys.stderr)
    raise SystemExit(1)


def check(cond: bool, msg: str) -> None:
    if not cond:
        fail(msg)


def reset_metadata() -> None:
    """Clear the shared CI metadata database before a self-contained run.

    Only used when ``E2E_RESET_META=1`` (the CI job runs this scenario after
    the existing cleanup e2e in the same database).  The scenario itself uses
    a unique S3 prefix per run, but the global unified maintenance runner sees
    every table in the database, so a reset keeps the assertions and cleanup
    counters scoped to this run.
    """
    rc.psql((ROOT / "script/meta_cleanup.sql").read_text())
    rc.psql(
        "delete from maintenance_queue; delete from text_maintenance_queue; "
        "insert into namespace(namespace, properties, comment) "
        "values ('lakesoul_meta', '{}', '') on conflict (namespace) do nothing;"
    )


def to_uri(path: str) -> str:
    return path if path.startswith("s3://") else f"s3://{path.lstrip('/')}"


def active_files(catalog: LakeSoulCatalog, table: str) -> list[str]:
    files, _ = catalog._client.get_data_files_and_pks_by_table_name(
        table, namespace="default"
    )
    return [to_uri(p) for p in files]


def table_info(catalog: LakeSoulCatalog, table: str):
    return catalog._client.get_table_info_by_name(table, "default")


def run_with_stderr(fn):
    """Run a callable and capture its process-level stderr (native profiles)."""
    sys.stderr.flush()
    saved = os.dup(2)
    tmp = tempfile.TemporaryFile()
    os.dup2(tmp.fileno(), 2)
    try:
        result = fn()
    finally:
        os.dup2(saved, 2)
        os.close(saved)
    tmp.seek(0)
    captured = tmp.read().decode(errors="replace")
    tmp.close()
    return result, captured


def sql_ids(catalog: LakeSoulCatalog, table: str, sql: str) -> list[int]:
    rows = catalog.session().sql(sql)
    return [int(v) for v in rows.column("id").to_pylist()]


def query_text(catalog, table, term, *, limit=1000, where_extra="", by_score=True):
    literal = term.replace("'", "''")
    if by_score:
        order = f"ORDER BY text_score(body, '{literal}') DESC"
    else:
        order = "ORDER BY id"
    extra = f" AND {where_extra}" if where_extra else ""
    sql = (
        f'SELECT id FROM "lakesoul"."default"."{table}" '
        f"WHERE text_match(body, '{literal}'){extra} {order} LIMIT {limit}"
    )
    return sql_ids(catalog, table, sql)


def query_count(catalog, table, where=""):
    extra = f" WHERE {where}" if where else ""
    sql = f'SELECT count(*) AS n FROM "lakesoul"."default"."{table}"{extra}'
    rows = catalog.session().sql(sql)
    return int(rows.column("n").to_pylist()[0])


def tokens(body: str) -> set[str]:
    return {t for t in re.split(r"[^0-9A-Za-z]+", (body or "").lower()) if t}


def expected_ids(rows: dict[int, str], term: str) -> list[int]:
    return sorted(i for i, body in rows.items() if term in tokens(body))


def check_queries(
    catalog, table, rows, terms, phase, *, expect_fast: bool | None = None
):
    """Check count, filtered/ordered and score queries; verify fast-path profile."""
    mark = f"{table}/{phase}"
    n = query_count(catalog, table)
    check(n == len(rows), f"{mark}: row count {n} != {len(rows)}")
    profile_fast = 0
    for term in terms:
        exp = expected_ids(rows, term)
        got = query_text(catalog, table, term, limit=1000, by_score=False)
        check(
            sorted(got) == exp,
            f"{mark}: term {term!r} index ids {sorted(got)} != expected {exp}",
        )
        # Score-ordered top-k via the normal query path, and exact-path reference
        # forced by a residual predicate (disables index-only fast path).
        got_order, err = run_with_stderr(
            lambda: query_text(catalog, table, term, limit=50, by_score=True)
        )
        ref_order, ref_err = run_with_stderr(
            lambda: query_text(
                catalog, table, term, limit=50, by_score=True, where_extra="id >= 0"
            )
        )
        check(
            got_order == ref_order,
            f"{mark}: score order differs from exact for {term!r}: {got_order} != {ref_order}",
        )
        check(
            "text_index_only" not in ref_err,
            f"{mark}: residual filter unexpectedly used index-only path for {term!r}",
        )
        if "text_index_only candidates=" in err:
            profile_fast += 1
        if expect_fast is True:
            check(
                "text_index_only candidates=" in err,
                f"{mark}: expected index-only fast path for {term!r}; stderr={err[-800:]}",
            )
        elif expect_fast is False:
            check(
                "text_index_only candidates=" not in err,
                f"{mark}: expected exact fallback before text catch-up for {term!r}; stderr={err[-800:]}",
            )
        # Residual predicate query: must return the exact filtered set.
        got_filter = query_text(
            catalog, table, term, limit=1000, by_score=False, where_extra="id >= 30"
        )
        check(
            got_filter == [i for i in exp if i >= 30],
            f"{mark}: residual filter ids wrong for {term!r}: {got_filter}",
        )
    log(
        f"{mark}: {len(terms)} terms OK; profile fast queries {profile_fast}/{len(terms)}; rows={n}"
    )
    return profile_fast


def text_prefix(table_path: str) -> str:
    root = table_path.removeprefix(f"s3://{rc.BUCKET}/").rstrip("/")
    return f"{root}/_text_index/"


def text_commits(table_path: str):
    """Latest text index commit per shard (generation/version descending)."""
    prefix = text_prefix(table_path)
    out = rc.psql(
        "select distinct on (s.shard_id) s.index_prefix, c.generation, c.version, "
        "c.segments::text, c.mutation_records, c.mutation_head "
        "from index_shard s join index_commit c on c.shard_id = s.shard_id "
        f"where s.kind = 'text' and s.index_prefix like '{prefix}%' "
        "order by s.shard_id, c.generation desc, c.version desc;"
    )
    commits = []
    for line in out.splitlines():
        if not line.strip():
            continue
        prefix, gen, ver, segs, mut_records, mut_head = line.split("|")
        commits.append(
            {
                "prefix": prefix,
                "generation": int(gen),
                "version": int(ver),
                "segments": json.loads(segs),
                "mutation_records": int(mut_records),
                "mutation_head": mut_head or "",
            }
        )
    return commits


def split_filenames(commits) -> set[str]:
    return {
        seg.get("filename")
        for c in commits
        for seg in c["segments"]
        if seg.get("filename")
    }


def split_data_files(commits) -> set[str]:
    return {
        to_uri(path)
        for c in commits
        for seg in c["segments"]
        for path in seg.get("data_files", [])
    }


def check_text_coverage(
    table,
    table_path,
    active,
    phase,
    *,
    expect_one_split_per_shard=True,
    allow_cdc=False,
):
    commits = text_commits(table_path)
    check(
        len(commits) == 4,
        f"{table}/{phase}: expected 4 text shards, got {len(commits)}: {commits}",
    )
    covered = split_data_files(commits)
    check(
        covered == set(active),
        f"{table}/{phase}: text proof data_files {sorted(covered)} != active data files {sorted(active)}",
    )
    for c in commits:
        check(
            len(c["segments"]) > 0, f"{table}/{phase}: empty segments for {c['prefix']}"
        )
        if expect_one_split_per_shard:
            check(
                len(c["segments"]) == 1,
                f"{table}/{phase}: expected one split for {c['prefix']}, got {len(c['segments'])}",
            )
            seg = c["segments"][0]
            if allow_cdc:
                check(
                    seg.get("cdc_visibility_complete") is True,
                    f"{table}/{phase}: CDC rebuild split lacks cdc_visibility_complete: {seg}",
                )
            else:
                check(
                    seg.get("clean_chain") is True,
                    f"{table}/{phase}: rebuilt split is not clean_chain: {seg}",
                )
    log(
        f"{table}/{phase}: text coverage OK: {len(commits)} shards, "
        f"{sum(len(c['segments']) for c in commits)} splits, {len(covered)} data files, "
        f"mutation_records={[c['mutation_records'] for c in commits]}"
    )
    return commits


def run_index_maintenance_once(table_id: str, label: str) -> str:
    env = os.environ.copy()
    env["LAKESOUL_WAREHOUSE"] = rc.WAREHOUSE
    cmd = [
        rc.MAINTENANCE_BIN,
        "index_maintenance",
        "--once",
        "--table-id",
        table_id,
    ]
    log(f"running unified index_maintenance --once ({label})")
    res = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=300)
    with (RUNDIR / "index_maintenance_once.log").open("a") as f:
        f.write(f"\n=== {label} rc={res.returncode} ===\n{res.stdout}\n{res.stderr}\n")
    if res.returncode != 0:
        fail(
            f"index_maintenance --once ({label}) failed rc={res.returncode}: {res.stdout}\n{res.stderr}"
        )
    m = re.search(r"text_built=(\d+)", res.stdout)
    check(m is not None, f"cannot parse text_built from {res.stdout!r}")
    built = int(m.group(1))
    log(f"unified index_maintenance --once ({label}) -> text_built={built}")
    return res.stdout


def start_worker_and_maintenance(
    worker_port: int | None = None, metrics_port: int | None = None
):
    if worker_port is None:
        worker_port = int(os.environ.get("E2E_WORKER_PORT", "25163"))
    if metrics_port is None:
        metrics_port = int(os.environ.get("E2E_WORKER_METRICS_PORT", "19193"))
    worker_cmd = [
        rc.WORKER_BIN,
        "worker",
        "--bind",
        "127.0.0.1",
        "--port",
        str(worker_port),
        "--metrics-addr",
        f"127.0.0.1:{metrics_port}",
        "--worker-threads",
        "2",
        "--warehouse-prefix",
        rc.WAREHOUSE,
        "--endpoint",
        rc.ENDPOINT,
        "--s3-bucket",
        rc.BUCKET,
        "--s3-access-key",
        rc.ACCESS_KEY,
        "--s3-secret-key",
        rc.SECRET_KEY,
    ]
    worker, h1 = rc.start_process(worker_cmd, "worker")
    try:
        rc.wait_port("127.0.0.1", worker_port, process=worker, log_name="worker")
    except BaseException:
        rc.stop_process(worker)
        h1.close()
        raise
    maint_cmd = [
        rc.MAINTENANCE_BIN,
        "background_maintenance",
        "--discovery",
        "static",
        "--distributed-workers",
        f"http://127.0.0.1:{worker_port}",
        "--compaction-period-seconds",
        "2",
        "--clean-period-seconds",
        "2",
        "--history-retention-seconds",
        "86400",
        "--discard-retention-seconds",
        "1",
        "--l0-file-num-limit",
        "2",
        "--mirror-namespace",
        "lakesoul_meta",
        "--compaction-discovery",
        "sql",
        "--cleanup-discovery",
        "legacy",
        "--include-mirror-namespace=false",
        "--warehouse-prefix",
        rc.WAREHOUSE,
        "--endpoint",
        rc.ENDPOINT,
        "--s3-bucket",
        rc.BUCKET,
        "--s3-access-key",
        rc.ACCESS_KEY,
        "--s3-secret-key",
        rc.SECRET_KEY,
    ]
    maintenance, h2 = rc.start_process(maint_cmd, "maintenance")
    return worker, h1, maintenance, h2


def wait_compaction(table_id: str, target: int, worker, maintenance, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if worker.poll() is not None:
            fail(f"worker exited rc={worker.returncode}")
        if maintenance.poll() is not None:
            fail(f"background_maintenance exited rc={maintenance.returncode}")
        n = int(
            rc.psql(
                f"select count(*) from partition_info where table_id='{table_id}' and commit_op='CompactionCommit';"
            )
        )
        if n >= target:
            return n
        time.sleep(0.5)
    fail(f"compaction did not reach {target} commits within {timeout}s")


def wait_cleanup(retired: set[str], worker, maintenance, timeout=120):
    store = rc.s3_store()
    deadline = time.time() + timeout
    while time.time() < deadline:
        if worker.poll() is not None:
            fail(f"worker exited rc={worker.returncode}")
        if maintenance.poll() is not None:
            fail(f"background_maintenance exited rc={maintenance.returncode}")
        leftovers = [
            p
            for p in retired
            if rc.s3_exists(store, to_uri(p))
            or rc.s3_exists(store, to_uri(p) + ".blobref")
        ]
        if not leftovers:
            break
        time.sleep(0.5)
    else:
        fail(f"{len(retired)} retired data files still exist: {sorted(leftovers)[:3]}")
    deadline = time.time() + timeout
    while time.time() < deadline:
        n = int(rc.psql("select count(*) from discard_compressed_file_info;"))
        if n == 0:
            break
        time.sleep(0.5)
    else:
        fail("discard rows were not acknowledged in time")
    log(f"cleanup OK: {len(retired)} retired data files deleted, discard=0")


def seed_mirror(catalog, table):
    rc.seed_mirror(catalog, rc._mirror_tables, table)


def drop_table_if_exists(catalog, table):
    try:
        catalog.drop_table(table, namespace="default", if_exists=True)
    except Exception as error:  # noqa: BLE001
        log(f"drop_table({table}) ignored: {error}")


def write_rows(table, rows: list[dict], schema: pa.Schema):
    data = pa.Table.from_pylist(rows, schema=schema)
    table.write_arrow(data, format="parquet")


# ---------------------------------------------------------------------------
# Scenario 1: non-CDC upsert + text maintenance + data compaction/cleanup
# ---------------------------------------------------------------------------
def scenario_non_cdc(catalog: LakeSoulCatalog, mirrors: dict):
    table = "text_compaction_e2e"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("body", pa.string()),
            pa.field("ts", pa.int64()),
        ]
    )
    log("=== scenario non-CDC: create text-indexed 4-bucket table ===")
    drop_table_if_exists(catalog, table)
    t = catalog.create_table(
        table,
        path=f"s3://{rc.BUCKET}/{rc.PREFIX}/default/{table}",
        schema=schema,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
        text_index=[{"column": "body", "tokenizer": "default", "gc_grace_seconds": 0}],
    )
    info = table_info(catalog, table)
    table_id = info.table_id
    live: dict[int, str] = {}

    def apply(rows: list[tuple[int, str]]):
        now_ms = int(time.time() * 1000)
        data = [{"id": i, "body": b, "ts": now_ms} for i, b in rows]
        for i, b in rows:
            live[i] = b
        write_rows(t, data, schema)

    # 4 write rounds => 4 files per bucket (16 active files) before compaction.
    apply([(i, f"base group{i % 11} item{i}") for i in range(200)])
    apply(
        [(i, f"updated apple round1 group{i % 11}") for i in range(60)]
        + [(i, f"inserted banana round1 group{i % 11}") for i in range(200, 240)]
    )
    apply(
        [(i, f"changed cherry round2 group{i % 11}") for i in range(30, 90)]
        + [(i, f"inserted banana round2 group{i % 11}") for i in range(240, 280)]
    )
    apply(
        [(i, f"final durian round3 group{i % 11}") for i in range(20)]
        + [(i, f"inserted fig round3 group{i % 11}") for i in range(280, 300)]
        + [(300, "")]
    )
    log(f"wrote 4 rounds, live rows={len(live)}")

    before = active_files(catalog, table)
    check(
        len(before) == 16,
        f"expected 16 active data files before compaction, got {len(before)}: {before}",
    )
    build = run_index_maintenance_once(table_id, "noncdc initial build")
    check("text_built=4" in build, f"expected 4 rebuilt shards, output: {build}")
    active = active_files(catalog, table)
    commits = check_text_coverage(table, info.table_path, active, "initial")
    initial_splits = split_filenames(commits)
    check_queries(
        catalog,
        table,
        live,
        ["apple", "cherry", "durian", "banana", "fig", "base", "round1", "group3"],
        "initial",
        expect_fast=True,
    )

    seed_mirror(catalog, table)
    worker, h1, maintenance, h2 = start_worker_and_maintenance(25161, 19191)
    try:
        wait_compaction(table_id, 1, worker, maintenance)
        deadline = time.time() + 60
        while time.time() < deadline:
            after = active_files(catalog, table)
            if len(after) == 4:
                break
            time.sleep(0.5)
        else:
            fail(f"active data files did not drop to 4: {active_files(catalog, table)}")
        retired = set(before) - set(after)
        check(
            len(retired) == 16,
            f"expected all 16 pre-compaction data files retired, got {len(retired)}",
        )
        log(
            f"compaction OK: active data files {len(before)} -> {len(after)}, retired {len(retired)}"
        )
        wait_cleanup(retired, worker, maintenance)

        # Control plane still carries the old text proof: queries must fall back
        # to exact scanning and stay correct before the text worker catches up.
        stale_commits = text_commits(info.table_path)
        check(
            split_data_files(stale_commits) == set(before),
            "text proof must still cover the pre-compaction data files before catch-up",
        )
        _ = check_queries(
            catalog,
            table,
            live,
            ["apple", "cherry", "durian", "banana", "fig", "base", "round1", "group3"],
            "before-text-catchup",
            expect_fast=False,
        )
        out = run_index_maintenance_once(table_id, "noncdc after data compaction")
        check(
            "text_built=4" in out,
            f"expected rebuild of 4 shards after data compaction, output: {out}",
        )
        commits2 = check_text_coverage(table, info.table_path, after, "rebuilt")
        new_splits = split_filenames(commits2)
        check(
            new_splits.isdisjoint(initial_splits), "rebuild reused old split filenames"
        )
        table_root = info.table_path.rstrip("/")
        keys_after_rebuild = rc.scenarios._list_files(table_root)
        leaked = sorted(
            name
            for name in initial_splits
            if any(key.endswith("/" + name) for key in keys_after_rebuild)
        )
        check(
            not leaked,
            f"old text split objects were not GC'd (gc_grace_seconds=0): {leaked}",
        )
        log(
            f"text GC OK: old splits {len(initial_splits)} removed, new splits {len(new_splits)}"
        )
        check_queries(
            catalog,
            table,
            live,
            ["apple", "cherry", "durian", "banana", "fig", "base", "round1", "group3"],
            "after-text-catchup",
            expect_fast=True,
        )

        # Cycle 2: new upserts while the compacted data files are active; text
        # catch-up appends a mutation-backed chain, query remains exact+fast.
        apply(
            [(i, f"updated kiwi cycle2 group{i % 11}") for i in range(100, 130)]
            + [(i, f"inserted lime cycle2 group{i % 11}") for i in range(301, 321)]
        )
        apply(
            [(i, f"updated mango cycle2 group{i % 11}") for i in range(110, 140)]
            + [(i, f"inserted olive cycle2 group{i % 11}") for i in range(321, 341)]
        )
        log(f"cycle2 wrote 2 rounds, live rows={len(live)}")
        active2 = active_files(catalog, table)
        check(
            len(active2) == 12,
            f"expected 12 active files after cycle2 writes, got {len(active2)}",
        )
        out = run_index_maintenance_once(table_id, "noncdc cycle2 incremental")
        check("text_built=4" in out, f"expected 4 incremental shards, output: {out}")
        commits3 = text_commits(info.table_path)
        covered3 = split_data_files(commits3)
        check(
            covered3 == set(active2),
            f"incremental text proof does not cover active files: {sorted(covered3)} vs {sorted(active2)}",
        )
        check_queries(
            catalog,
            table,
            live,
            [
                "apple",
                "cherry",
                "durian",
                "banana",
                "fig",
                "base",
                "round1",
                "kiwi",
                "lime",
                "mango",
                "olive",
                "group3",
            ],
            "cycle2-incremental",
            expect_fast=True,
        )

        # Second data compaction: retire the compacted base + both upsert rounds.
        before2 = active2
        seed_mirror(catalog, table)
        wait_compaction(table_id, 2, worker, maintenance)
        deadline = time.time() + 60
        while time.time() < deadline:
            after2 = active_files(catalog, table)
            if len(after2) == 4:
                break
            time.sleep(0.5)
        else:
            fail(
                f"cycle2 active data files did not drop to 4: {active_files(catalog, table)}"
            )
        retired2 = set(before2) - set(after2)
        check(
            len(retired2) == 12,
            f"expected all 12 pre-compaction files retired in cycle2, got {len(retired2)}",
        )
        log(f"cycle2 compaction OK: {len(before2)} -> {len(after2)} active data files")
        wait_cleanup(retired2, worker, maintenance)
        check_queries(
            catalog,
            table,
            live,
            [
                "apple",
                "cherry",
                "durian",
                "banana",
                "fig",
                "base",
                "round1",
                "kiwi",
                "lime",
                "mango",
                "olive",
                "group3",
            ],
            "cycle2-before-text-catchup",
            expect_fast=False,
        )
        out = run_index_maintenance_once(
            table_id, "noncdc cycle2 after data compaction"
        )
        check(
            "text_built=4" in out,
            f"expected rebuild of 4 shards in cycle2, output: {out}",
        )
        commits4 = check_text_coverage(table, info.table_path, after2, "cycle2-rebuilt")
        check_queries(
            catalog,
            table,
            live,
            [
                "apple",
                "cherry",
                "durian",
                "banana",
                "fig",
                "base",
                "round1",
                "kiwi",
                "lime",
                "mango",
                "olive",
                "group3",
            ],
            "cycle2-after-text-catchup",
            expect_fast=True,
        )
        check(
            not split_filenames(commits4) & split_filenames(commits3),
            "cycle2 rebuild reused old splits",
        )
        log("non-CDC scenario PASS")
    finally:
        rc.stop_process(maintenance)
        rc.stop_process(worker)


# ---------------------------------------------------------------------------
# Scenario 2: CDC upsert/delete + data compaction/cleanup + text maintenance
# ---------------------------------------------------------------------------
def scenario_cdc(catalog: LakeSoulCatalog, mirrors: dict):
    table = "text_compaction_cdc_e2e"
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("body", pa.string()),
            pa.field("op", pa.string(), nullable=False),
        ]
    )
    log("=== scenario CDC: create text-indexed CDC 4-bucket table ===")
    drop_table_if_exists(catalog, table)
    t = catalog.create_table(
        table,
        path=f"s3://{rc.BUCKET}/{rc.PREFIX}/default/{table}",
        schema=schema,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={
            "file_format": "parquet",
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
        text_index=[{"column": "body", "tokenizer": "default", "gc_grace_seconds": 0}],
    )
    info = table_info(catalog, table)
    table_id = info.table_id
    live: dict[int, str] = {}

    def apply(rows: list[tuple[int, str, str]]):
        data = [{"id": i, "body": b, "op": op} for i, b, op in rows]
        for i, b, op in rows:
            if op == "delete":
                live.pop(i, None)
            else:
                live[i] = b
        write_rows(t, data, schema)

    # 4 CDC write rounds => 4 files per bucket before compaction.
    apply([(i, f"base plain{i} group{i % 7}", "insert") for i in range(160)])
    apply([(i, f"updated apple round1 group{i % 7}", "update") for i in range(40)])
    apply(
        [(i, f"deleted banana round1 group{i % 7}", "delete") for i in range(40, 70)]
        + [
            (i, f"inserted cherry round1 group{i % 7}", "insert")
            for i in range(160, 180)
        ]
    )
    apply(
        [(i, f"updated durian round2 group{i % 7}", "update") for i in range(20, 50)]
        + [
            (i, f"inserted elder round2 group{i % 7}", "insert")
            for i in range(180, 200)
        ]
    )
    log(f"CDC wrote 4 rounds, visible rows={len(live)}")

    before = active_files(catalog, table)
    check(
        len(before) == 16,
        f"expected 16 active CDC data files before compaction, got {len(before)}: {before}",
    )
    build = run_index_maintenance_once(table_id, "cdc initial build")
    check("text_built=4" in build, f"expected 4 rebuilt CDC shards, output: {build}")
    active = active_files(catalog, table)
    commits = check_text_coverage(
        table, info.table_path, active, "initial", allow_cdc=True
    )
    check_queries(
        catalog,
        table,
        live,
        ["base", "apple", "cherry", "durian", "elder", "banana", "group3"],
        "cdc-initial",
        expect_fast=True,
    )
    check(
        len(live) == 180, f"test setup: expected 180 CDC-visible rows, got {len(live)}"
    )
    check(
        expected_ids(live, "banana") == [],
        "test setup: deleted banana rows should not be visible",
    )
    check(
        all(i not in live for i in range(50, 70)),
        "test setup: deleted ids 50..69 still in live map",
    )
    # 0..19 stay apple; 20..39 were updated to durian; 40..49 were deleted and then
    # resurrected by the later update (CDC upsert semantics).
    check(
        set(expected_ids(live, "apple")) == set(range(0, 20)),
        "CDC apple visibility drifted",
    )
    check(
        set(expected_ids(live, "durian")) == set(range(20, 50)),
        "CDC durian visibility drifted",
    )

    seed_mirror(catalog, table)
    worker, h1, maintenance, h2 = start_worker_and_maintenance(25162, 19192)
    try:
        wait_compaction(table_id, 1, worker, maintenance)
        deadline = time.time() + 60
        while time.time() < deadline:
            after = active_files(catalog, table)
            if len(after) == 4:
                break
            time.sleep(0.5)
        else:
            fail(
                f"CDC active data files did not drop to 4: {active_files(catalog, table)}"
            )
        retired = set(before) - set(after)
        check(
            len(retired) == 16,
            f"expected all 16 pre-compaction CDC data files retired, got {len(retired)}",
        )
        log(f"CDC compaction OK: {len(before)} -> {len(after)} active data files")
        wait_cleanup(retired, worker, maintenance)

        check_queries(
            catalog,
            table,
            live,
            ["base", "apple", "cherry", "durian", "elder", "banana", "group3"],
            "cdc-before-text-catchup",
            expect_fast=False,
        )
        out = run_index_maintenance_once(table_id, "cdc after data compaction")
        check("text_built=4" in out, f"expected rebuild of 4 CDC shards, output: {out}")
        commits2 = check_text_coverage(
            table, info.table_path, after, "cdc-rebuilt", allow_cdc=True
        )
        check_queries(
            catalog,
            table,
            live,
            ["base", "apple", "cherry", "durian", "elder", "banana", "group3"],
            "cdc-after-text-catchup",
            expect_fast=True,
        )
        check(
            not split_filenames(commits2) & split_filenames(commits),
            "CDC rebuild reused old splits",
        )
        log("CDC scenario PASS")
    finally:
        rc.stop_process(maintenance)
        rc.stop_process(worker)


def main() -> None:
    if len(sys.argv) > 2:
        raise SystemExit("usage: text_compaction_e2e.py [all|noncdc|cdc]")
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    if only not in ("all", "noncdc", "cdc"):
        raise SystemExit(f"invalid scenario {only!r}; expected all, noncdc, or cdc")
    log(f"start run={RUN_ID} artifact={RUNDIR} warehouse={rc.WAREHOUSE}")
    if os.environ.get("E2E_RESET_META") == "1":
        log("resetting metadata database (E2E_RESET_META=1)")
        reset_metadata()
    rc.psql(
        "insert into namespace(namespace, properties, comment) "
        "values ('lakesoul_meta', '{}', '') on conflict (namespace) do nothing;"
    )
    catalog = LakeSoulCatalog(
        pg_url=rc.PG_URL,
        pg_username=rc.PG_USER,
        pg_password=rc.PG_PASS,
        namespace="default",
        object_store_options=rc.S3_OPTIONS,
        warehouse_prefix=f"s3://{rc.BUCKET}",
    )
    try:
        if only in ("all", "noncdc"):
            rc._mirror_tables = rc.create_mirror_tables(catalog)
            scenario_non_cdc(catalog, rc._mirror_tables)
        if only in ("all", "cdc"):
            rc._mirror_tables = rc.create_mirror_tables(catalog)
            scenario_cdc(catalog, rc._mirror_tables)
        log("ALL PASS")
    finally:
        log("done")


if __name__ == "__main__":
    main()
