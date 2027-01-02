#!/usr/bin/env python3
"""Focused process-level e2e: LakeSoul data compaction/cleanup + vector maintenance.

Uses the existing production roles:
  * `lakesoul background_maintenance` (compaction coordinator + cleanup) with
    the existing distributed worker (`lakesoul worker`);
  * the unified `lakesoul index_maintenance --once` process (vector catch-up,
    delta publication and retrain).

Two scenarios mirror :mod:`text_compaction_e2e` for vector-indexed tables:

* ``noncdc`` -- 4-bucket upsert table: initial vector build; data
  compaction/cleanup with stale vector proof; rebuild after compaction; an
  incremental delta; stale-mutation retrain; a second data compaction/cleanup
  and rebuild.
* ``cdc`` -- 4-bucket CDC table: CDC-aware initial build; data compaction and
  cleanup; CDC-aware rebuild; an incremental update/delete/insert/resurrect
  round whose proof must keep deleted rows invisible.

The generic process/PostgreSQL/S3 plumbing is shared with
:mod:`text_compaction_e2e`; vector proof, generation, segment and exact-query
assertions live here.  This script is wired into
`.github/workflows/rust-compaction-clean-e2e.yml`; vector index
maintenance/consolidation/GC behaviour is also covered by the Rust contract
tests run by CI.

Run either from the repository root with the Python package on ``PYTHONPATH``::

    PYTHONPATH="$PWD/python/src" python/.venv/bin/python \
        script/ci/vector_compaction_e2e.py [all|noncdc|cdc]

Environment (all optional; the shared ``rust_compaction_clean_e2e`` helper
supplies CI/local defaults):

* ``LAKESOUL_PG_URL`` / ``LAKESOUL_PG_USERNAME`` / ``LAKESOUL_PG_PASSWORD`` --
  metadata database (use a dedicated database for these scenarios).
* ``RUSTFS_ENDPOINT`` / ``RUSTFS_ACCESS_KEY`` / ``RUSTFS_SECRET_KEY`` and
  ``LAKESOUL_TEST_S3_BUCKET`` -- S3-compatible store and bucket.
* ``E2E_S3_PREFIX`` -- object prefix root (default ``vector-compaction-e2e``).
* ``E2E_ARTIFACT_DIR`` -- logs (``index_maintenance_once.log``,
  ``worker.log``, ``maintenance.log``).
* ``E2E_RESET_META=1`` -- run ``script/meta_cleanup.sql`` and clear the
  maintenance queues first (used when one metadata DB is shared).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
os.environ.setdefault("E2E_ARTIFACT_DIR", "/tmp/ls_vector_compaction_e2e")
os.environ.setdefault("E2E_S3_PREFIX", "vector-compaction-e2e")

sys.path.insert(0, str(ROOT / "script/ci"))
import pyarrow as pa  # noqa: E402
import text_compaction_e2e as base  # noqa: E402
from lakesoul import LakeSoulCatalog  # noqa: E402

rc = base.rc
RUNDIR = base.RUNDIR

DIM = 8
NLIST = 4
TOPK = 5
VECTOR_INDEX = [
    {"column": "vec", "dim": DIM, "nlist": NLIST, "total_bits": 7, "metric": "IP"}
]
VECTOR_REPORT_RE = re.compile(
    r"vector=VectorWorkerReport \{.*?catchup: VerifiedMaintenanceReport \{ "
    r"published: (\d+), rebuilt: (\d+), delta: (\d+), noop: (\d+)",
    re.S,
)

# Dedicated worker/metrics ports so the vector scenarios can run alongside the
# text e2e (25161-25163) without colliding. Worker ports stay below Linux's
# default ephemeral range (32768-60999) so outbound connections cannot grab
# them and make the worker fail to bind with EADDRINUSE.
NONCDC_COMPACT_1_PORTS = (25164, 19194)
NONCDC_COMPACT_2_PORTS = (25166, 19196)
CDC_COMPACT_PORTS = (25165, 19195)


def log(msg: str) -> None:
    print(f"[vector-compaction-e2e] {msg}", flush=True)


def fail(msg: str) -> None:
    print(f"[vector-compaction-e2e] FAIL: {msg}", file=sys.stderr, flush=True)
    for name in ("index_maintenance_once", "worker", "maintenance"):
        path = RUNDIR / f"{name}.log"
        if path.exists():
            text = path.read_text(errors="ignore")
            print(f"--- {name}.log (last 100 lines) ---", file=sys.stderr)
            print("\n".join(text.splitlines()[-100:]), file=sys.stderr)
    raise SystemExit(1)


def check(cond: bool, msg: str) -> None:
    if not cond:
        fail(msg)


# Reuse the shared process/compaction helpers with this scenario's log prefix
# and artifact directory.
base.log = log
base.fail = fail
base.check = check


def vector_path(table: str) -> str:
    return f"s3://{rc.BUCKET}/{rc.PREFIX}/default/{table}"


def vec_for(row_id: int, body: str) -> list[float]:
    digest = hashlib.sha256(f"{row_id}:{body}".encode()).digest()
    values = [((byte / 255.0) * 2.0 - 1.0) for byte in digest[:DIM]]
    norm = math.sqrt(sum(value * value for value in values)) or 1.0
    return [value / norm for value in values]


def expected_ids_for_query(
    live: dict[int, str], query: list[float], top_k: int = TOPK
) -> list[int]:
    scored = sorted(
        (
            (sum(a * b for a, b in zip(vec_for(row_id, body), query)), row_id)
            for row_id, body in live.items()
        ),
        reverse=True,
    )
    return [row_id for _, row_id in scored[:top_k]]


def pick_query_ids(live: dict[int, str], candidates: list[int]) -> list[int]:
    ids = [row_id for row_id in candidates if row_id in live]
    check(bool(ids), f"no live query ids among {candidates}")
    return ids


def property_flag(props: dict, name: str) -> bool:
    value = props.get(name)
    if isinstance(value, bool):
        return value
    return str(value).lower() in ("true", "1")


def search_exact(catalog: LakeSoulCatalog, table: str, query: list[float]) -> list[int]:
    rows = catalog.table(table).search(
        query, column="vec", top_k=TOPK, rerank="exact", nprobe=NLIST
    )
    return [int(value) for value in rows.column("id").to_pylist()]


def check_vector_search(
    catalog: LakeSoulCatalog,
    table: str,
    live: dict[int, str],
    phase: str,
    query_ids: list[int],
) -> None:
    mark = f"{table}/{phase}"
    for query_id in query_ids:
        check(query_id in live, f"{mark}: query id {query_id} is not live")
        query = vec_for(query_id, live[query_id])
        expected = expected_ids_for_query(live, query)
        got = search_exact(catalog, table, query)
        check(
            got == expected,
            f"{mark}: exact vector top-{TOPK} mismatch for query id {query_id}: "
            f"got={got} expected={expected}",
        )
    log(f"{mark}: exact vector top-{TOPK} OK for query ids {query_ids}")


def check_vector_count(
    catalog: LakeSoulCatalog, table: str, live: dict[int, str], phase: str
) -> None:
    count = base.query_count(catalog, table)
    check(
        count == len(live), f"{table}/{phase}: visible row count {count} != {len(live)}"
    )
    log(f"{table}/{phase}: visible row count {count} OK")


def check_no_fast_path_plan(
    catalog: LakeSoulCatalog,
    table: str,
    live: dict[int, str],
    phase: str,
    query_id: int,
) -> None:
    query = vec_for(query_id, live[query_id])
    with catalog.session(reuse=False) as session:
        sql = catalog.table(table).to_sql(query, top_k=TOPK)
        plan = session.explain(sql)
    check(
        "LakeSoulVectorSearchExec" not in plan,
        f"{table}/{phase}: expected exact fallback before vector catch-up, "
        f"but SQL plan contains LakeSoulVectorSearchExec",
    )
    log(f"{table}/{phase}: SQL plan correctly falls back without vector fast path")


def check_vector_fast_path(
    catalog: LakeSoulCatalog,
    table: str,
    live: dict[int, str],
    phase: str,
    query_id: int,
) -> None:
    mark = f"{table}/{phase}"
    query = vec_for(query_id, live[query_id])
    expected = expected_ids_for_query(live, query)
    with catalog.session(reuse=False) as session:
        session.set_vector_search(rerank="exact", nprobe=NLIST)
        sql = catalog.table(table).to_sql(query, top_k=TOPK)
        plan = session.explain(sql)
        check(
            "LakeSoulVectorSearchExec" in plan,
            f"{mark}: vector index fast path missing from SQL plan for query id {query_id}",
        )
        got = [int(value) for value in session.sql(sql).column("id").to_pylist()]
    check(
        got == expected,
        f"{mark}: SQL exact top-{TOPK} mismatch for query id {query_id}: "
        f"got={got} expected={expected}",
    )
    log(
        f"{mark}: vector fast path OK (LakeSoulVectorSearchExec); "
        f"SQL exact top-{TOPK} matches query id {query_id}"
    )


def run_index_maintenance_once(table_id: str, label: str) -> tuple[str, dict]:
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
    with (RUNDIR / "index_maintenance_once.log").open("a") as handle:
        handle.write(
            f"\n=== {label} rc={res.returncode} ===\n{res.stdout}\n{res.stderr}\n"
        )
    if res.returncode != 0:
        fail(
            f"index_maintenance --once ({label}) failed rc={res.returncode}: "
            f"{res.stdout}\n{res.stderr}"
        )
    match = VECTOR_REPORT_RE.search(res.stdout)
    check(
        match is not None,
        f"cannot parse vector worker report from unified output: {res.stdout[-1500:]!r}",
    )
    report = {
        "published": int(match.group(1)),
        "rebuilt": int(match.group(2)),
        "delta": int(match.group(3)),
        "noop": int(match.group(4)),
    }
    check(
        report["published"] == report["rebuilt"] + report["delta"],
        f"vector worker report is inconsistent: {report}",
    )
    log(
        f"unified index_maintenance --once ({label}) -> vector published="
        f"{report['published']}, rebuilt={report['rebuilt']}, delta={report['delta']}, "
        f"noop={report['noop']}"
    )
    return res.stdout, report


def vector_commits(table_path: str) -> list[dict]:
    """Latest non-superseded vector commit per shard, with proof metadata."""
    root = table_path.removeprefix(f"s3://{rc.BUCKET}/").rstrip("/")
    prefix = f"{root}/_vector_index/"
    out = rc.psql(
        "select distinct on (s.shard_id) s.shard_id, s.index_prefix, "
        "c.commit_id, c.generation, c.version, c.mutation_records, "
        "c.covered_files::text, c.segments::text, "
        "p.visibility_complete, p.cdc_visibility_complete "
        "from index_shard s join index_commit c on c.shard_id = s.shard_id "
        "left join index_source_snapshot p on p.commit_id = c.commit_id "
        f"where s.kind = 'vector' and s.index_prefix like '{prefix}%' "
        "and c.superseded_at is null "
        "order by s.shard_id, c.generation desc, c.version desc;"
    )
    commits = []
    for line in out.splitlines():
        if not line.strip():
            continue
        (
            shard_id,
            index_prefix,
            commit_id,
            generation,
            version,
            mutation_records,
            covered_raw,
            segments_raw,
            visibility,
            cdc_visibility,
        ) = line.split("|", 9)
        covered = json.loads(covered_raw) if covered_raw else []
        segments = json.loads(segments_raw) if segments_raw else []
        commits.append(
            {
                "shard_id": int(shard_id),
                "prefix": index_prefix,
                "commit_id": int(commit_id),
                "generation": int(generation),
                "version": int(version),
                "mutation_records": int(mutation_records),
                "covered_paths": {
                    base.to_uri(item["path"]) for item in covered if item.get("path")
                },
                "segments": segments,
                "vector_count": sum(
                    int(segment.get("num_vectors", 0)) for segment in segments
                ),
                "visibility_complete": visibility == "t",
                "cdc_visibility_complete": cdc_visibility == "t",
            }
        )
    return commits


def check_proof_common(
    table: str,
    table_path: str,
    active: list[str],
    phase: str,
    *,
    cdc: bool,
) -> tuple[list[dict], int]:
    commits = vector_commits(table_path)
    check(
        len(commits) == 4,
        f"{table}/{phase}: expected 4 vector shards, got {len(commits)}: {commits}",
    )
    covered = set().union(*(commit["covered_paths"] for commit in commits))
    check(
        covered == set(active),
        f"{table}/{phase}: vector proof covers {sorted(covered)} "
        f"!= active data files {sorted(active)}",
    )
    generations = {commit["generation"] for commit in commits}
    check(
        len(generations) == 1,
        f"{table}/{phase}: vector shards have mixed generations: {generations}",
    )
    for commit in commits:
        check(
            commit["visibility_complete"],
            f"{table}/{phase}: vector commit lacks visibility_complete: {commit}",
        )
        if cdc:
            check(
                commit["cdc_visibility_complete"],
                f"{table}/{phase}: CDC vector commit lacks cdc_visibility_complete: "
                f"{commit}",
            )
    return commits, next(iter(generations))


def check_vector_rebuild(
    table: str,
    table_path: str,
    active: list[str],
    live: dict[int, str],
    phase: str,
    *,
    generation: int,
    cdc: bool,
) -> list[dict]:
    commits, actual_generation = check_proof_common(
        table, table_path, active, phase, cdc=cdc
    )
    check(
        actual_generation == generation,
        f"{table}/{phase}: expected generation {generation}, got {actual_generation}",
    )
    for commit in commits:
        check(
            commit["version"] == 1,
            f"{table}/{phase}: rebuild must start at version 1: "
            f"{commit['prefix']} version={commit['version']}",
        )
        check(
            commit["mutation_records"] == 0,
            f"{table}/{phase}: rebuild left mutation chain: "
            f"{commit['prefix']} mutation_records={commit['mutation_records']}",
        )
        check(
            len(commit["segments"]) == NLIST,
            f"{table}/{phase}: expected {NLIST} segments after rebuild for "
            f"{commit['prefix']}, got {len(commit['segments'])}",
        )
    total_vectors = sum(commit["vector_count"] for commit in commits)
    check(
        total_vectors == len(live),
        f"{table}/{phase}: rebuilt vector count {total_vectors} != live rows "
        f"{len(live)}",
    )
    log(
        f"{table}/{phase}: rebuild proof OK: shards=4 generation={actual_generation} "
        f"version=1 segments={NLIST} mutation_records=0 covered={len(active)} "
        f"vectors={total_vectors}"
    )
    return commits


def check_vector_delta(
    table: str,
    table_path: str,
    active: list[str],
    live: dict[int, str],
    phase: str,
    *,
    generation: int,
    cdc: bool,
) -> list[dict]:
    commits, actual_generation = check_proof_common(
        table, table_path, active, phase, cdc=cdc
    )
    check(
        actual_generation == generation,
        f"{table}/{phase}: delta must keep generation {generation}, "
        f"got {actual_generation}",
    )
    for commit in commits:
        check(
            commit["version"] > 1,
            f"{table}/{phase}: delta commit unexpectedly at version 1: "
            f"{commit['prefix']}",
        )
        check(
            commit["mutation_records"] > 0,
            f"{table}/{phase}: delta commit has empty mutation chain: "
            f"{commit['prefix']}",
        )
        check(
            len(commit["segments"]) > NLIST,
            f"{table}/{phase}: expected more than {NLIST} segments after delta "
            f"for {commit['prefix']}, got {len(commit['segments'])}",
        )
    total_vectors = sum(commit["vector_count"] for commit in commits)
    check(
        total_vectors >= len(live),
        f"{table}/{phase}: delta vector count {total_vectors} < live rows {len(live)}",
    )
    log(
        f"{table}/{phase}: delta proof OK: shards=4 generation={actual_generation} "
        f"versions={[commit['version'] for commit in commits]} "
        f"segments={[len(commit['segments']) for commit in commits]} "
        f"mutation_records={[commit['mutation_records'] for commit in commits]} "
        f"covered={len(active)} vectors={total_vectors}"
    )
    return commits


def check_stale_proof(
    table: str,
    table_path: str,
    expected_covered: list[str],
    active: list[str],
    phase: str,
) -> None:
    commits = vector_commits(table_path)
    check(len(commits) == 4, f"{table}/{phase}: expected 4 vector shards")
    covered = set().union(*(commit["covered_paths"] for commit in commits))
    check(
        covered == set(expected_covered),
        f"{table}/{phase}: stale vector proof covers {sorted(covered)} "
        f"!= previous files {sorted(expected_covered)}",
    )
    check(
        covered != set(active),
        f"{table}/{phase}: vector proof unexpectedly already covers active files",
    )
    log(
        f"{table}/{phase}: stale vector proof OK: still covers "
        f"{len(covered)} previous files while active={len(active)}"
    )


def check_cdc_ids(
    catalog: LakeSoulCatalog,
    table: str,
    live: dict[int, str],
    phase: str,
    ids: list[int],
) -> None:
    literal = ",".join(str(value) for value in ids)
    sql = (
        f'SELECT id FROM "lakesoul"."default"."{table}" '
        f"WHERE id IN ({literal}) ORDER BY id"
    )
    got = base.sql_ids(catalog, table, sql)
    expected = sorted(value for value in ids if value in live)
    check(
        got == expected,
        f"{table}/{phase}: CDC visibility mismatch for {ids}: got={got} "
        f"expected={expected}",
    )
    log(f"{table}/{phase}: CDC row visibility OK for ids {ids}")


def check_deleted_vector(
    catalog: LakeSoulCatalog,
    table: str,
    live: dict[int, str],
    phase: str,
    deleted_id: int,
    old_body: str,
) -> None:
    query = vec_for(deleted_id, old_body)
    expected = expected_ids_for_query(live, query)
    got = search_exact(catalog, table, query)
    check(
        got == expected,
        f"{table}/{phase}: exact deletion search mismatch for deleted id "
        f"{deleted_id}: got={got} expected={expected}",
    )
    check(
        deleted_id not in got,
        f"{table}/{phase}: deleted id {deleted_id} was returned by vector search",
    )
    log(
        f"{table}/{phase}: deleted row {deleted_id} excluded from exact vector "
        f"top-{TOPK}"
    )


def compact_and_clean(
    catalog: LakeSoulCatalog,
    table: str,
    table_id: str,
    *,
    target: int,
    ports: tuple[int, int],
    expected_before: int,
    label: str,
) -> tuple[list[str], list[str], set[str]]:
    rc._mirror_tables = rc.create_mirror_tables(catalog)
    base.seed_mirror(catalog, table)
    before = base.active_files(catalog, table)
    check(
        len(before) == expected_before,
        f"{label}: expected {expected_before} active data files before "
        f"compaction, got {len(before)}: {before}",
    )
    worker, _, maintenance, _ = base.start_worker_and_maintenance(*ports)
    try:
        base.wait_compaction(table_id, target, worker, maintenance, timeout=120)
        deadline = time.time() + 60
        while time.time() < deadline:
            if worker.poll() is not None:
                fail(f"{label}: worker exited rc={worker.returncode}")
            if maintenance.poll() is not None:
                fail(
                    f"{label}: background_maintenance exited "
                    f"rc={maintenance.returncode}"
                )
            after = base.active_files(catalog, table)
            if len(after) == 4:
                break
            time.sleep(0.5)
        else:
            fail(
                f"{label}: active data files did not drop to 4: "
                f"{base.active_files(catalog, table)}"
            )
        retired = set(before) - set(after)
        check(
            retired == set(before),
            f"{label}: expected all {len(before)} pre-compaction files retired, "
            f"retired={sorted(retired)} active={sorted(after)}",
        )
        check(
            not (set(before) & set(after)),
            f"{label}: compaction kept a pre-compaction file active: "
            f"{sorted(set(before) & set(after))}",
        )
        log(
            f"{label}: compaction OK: active data files {len(before)} -> "
            f"{len(after)}, retired {len(retired)}"
        )
        base.wait_cleanup(retired, worker, maintenance, timeout=120)
        return before, after, retired
    finally:
        rc.stop_process(maintenance)
        rc.stop_process(worker)


# ---------------------------------------------------------------------------
# Scenario 1: non-CDC upsert + vector maintenance + data compaction/cleanup
# ---------------------------------------------------------------------------
def scenario_non_cdc(catalog: LakeSoulCatalog) -> None:
    table = "vector_compaction_e2e"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("body", pa.string()),
            pa.field("ts", pa.int64()),
            pa.field("vec", pa.list_(pa.float32(), DIM)),
        ]
    )
    log("=== scenario non-CDC: create vector-indexed 4-bucket table ===")
    base.drop_table_if_exists(catalog, table)
    table_handle = catalog.create_table(
        table,
        path=vector_path(table),
        schema=schema,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
        vector_index=VECTOR_INDEX,
    )
    info = base.table_info(catalog, table)
    table_id = info.table_id
    live: dict[int, str] = {}

    def apply(rows: list[tuple[int, str]]) -> None:
        now_ms = int(time.time() * 1000)
        data = [
            {"id": row_id, "body": body, "ts": now_ms, "vec": vec_for(row_id, body)}
            for row_id, body in rows
        ]
        for row_id, body in rows:
            live[row_id] = body
        base.write_rows(table_handle, data, schema)

    # 4 write rounds => 4 files per bucket (16 active files) before compaction.
    apply([(row_id, f"base group{row_id % 11} item{row_id}") for row_id in range(200)])
    apply(
        [(row_id, f"updated apple round1 group{row_id % 11}") for row_id in range(60)]
        + [
            (row_id, f"inserted banana round1 group{row_id % 11}")
            for row_id in range(200, 240)
        ]
    )
    apply(
        [
            (row_id, f"changed cherry round2 group{row_id % 11}")
            for row_id in range(30, 90)
        ]
        + [
            (row_id, f"inserted banana round2 group{row_id % 11}")
            for row_id in range(240, 280)
        ]
    )
    apply(
        [(row_id, f"final durian round3 group{row_id % 11}") for row_id in range(20)]
        + [
            (row_id, f"inserted fig round3 group{row_id % 11}")
            for row_id in range(280, 300)
        ]
        + [(300, "")]
    )
    log(f"wrote 4 rounds, live rows={len(live)}")

    active0 = base.active_files(catalog, table)
    check(
        len(active0) == 16,
        f"expected 16 active data files before compaction, got "
        f"{len(active0)}: {active0}",
    )
    props = dict(catalog.table(table).properties)
    check(
        not property_flag(props, "vector_index_available"),
        "expected vector_index_available=false before the initial build, "
        f"got {props.get('vector_index_available')!r}",
    )
    query_ids = pick_query_ids(live, [3, 75, 120, 205, 285])
    check_vector_count(catalog, table, live, "before-initial-build")
    check_vector_search(catalog, table, live, "before-initial-build", query_ids)
    check_no_fast_path_plan(catalog, table, live, "before-initial-build", 3)

    _, report = run_index_maintenance_once(table_id, "noncdc initial build")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"initial build expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        active0,
        live,
        "initial",
        generation=1,
        cdc=False,
    )
    check(
        property_flag(dict(catalog.table(table).properties), "vector_index_available"),
        "expected vector_index_available=true after the initial build",
    )
    check_vector_fast_path(catalog, table, live, "initial", 3)
    check_vector_search(catalog, table, live, "initial", query_ids)

    # First data compaction: the old vector proof still covers all retired files
    # until index_maintenance catches up; exact queries must stay correct.
    before1, after1, _ = compact_and_clean(
        catalog,
        table,
        table_id,
        target=1,
        ports=NONCDC_COMPACT_1_PORTS,
        expected_before=16,
        label="noncdc compaction 1",
    )
    check_stale_proof(table, info.table_path, before1, after1, "before-catchup-1")
    check_vector_count(catalog, table, live, "before-catchup-1")
    check_vector_search(catalog, table, live, "before-catchup-1", query_ids)
    _, report = run_index_maintenance_once(table_id, "noncdc after compaction 1")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"compaction 1 catch-up expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        after1,
        live,
        "compaction-1-rebuild",
        generation=2,
        cdc=False,
    )
    check_vector_fast_path(catalog, table, live, "compaction-1-rebuild", 3)
    check_vector_search(catalog, table, live, "compaction-1-rebuild", query_ids)

    # Cycle 2: 2 upsert rounds on top of the compacted base.  The first
    # catch-up appends a delta in the same generation (mutation chain present).
    apply(
        [
            (row_id, f"updated kiwi cycle2 group{row_id % 11}")
            for row_id in range(100, 130)
        ]
        + [
            (row_id, f"inserted lime cycle2 group{row_id % 11}")
            for row_id in range(301, 321)
        ]
    )
    apply(
        [
            (row_id, f"updated mango cycle2 group{row_id % 11}")
            for row_id in range(110, 140)
        ]
        + [
            (row_id, f"inserted olive cycle2 group{row_id % 11}")
            for row_id in range(321, 341)
        ]
    )
    log(f"cycle2 wrote 2 rounds, live rows={len(live)}")
    active2 = base.active_files(catalog, table)
    check(
        len(active2) == 12,
        f"expected 12 active data files after cycle2 writes, got "
        f"{len(active2)}: {active2}",
    )
    query_ids2 = pick_query_ids(live, [3, 75, 120, 205, 285, 340])
    check_stale_proof(table, info.table_path, after1, active2, "cycle2-before-catchup")
    check_vector_count(catalog, table, live, "cycle2-before-catchup")
    check_vector_search(catalog, table, live, "cycle2-before-catchup", query_ids2)
    _, report = run_index_maintenance_once(table_id, "noncdc cycle2 delta")
    check(
        report["published"] == 4 and report["rebuilt"] == 0 and report["delta"] == 4,
        f"cycle2 catch-up expected published=4 rebuilt=0 delta=4, got {report}",
    )
    check_vector_delta(
        table,
        info.table_path,
        active2,
        live,
        "cycle2-delta",
        generation=2,
        cdc=False,
    )
    check_vector_fast_path(catalog, table, live, "cycle2-delta", 3)
    check_vector_search(catalog, table, live, "cycle2-delta", query_ids2)

    # Cycle 3: the mutation chain left by the cycle2 delta is above the
    # shard_max_delta_ratio threshold, so the next catch-up must retrain the
    # whole shard into a new generation (segments folded back to nlist,
    # mutation chain cleared).
    apply(
        [
            (row_id, f"updated papaya cycle3 group{row_id % 11}")
            for row_id in range(150, 180)
        ]
        + [
            (row_id, f"inserted quince cycle3 group{row_id % 11}")
            for row_id in range(341, 361)
        ]
    )
    log(f"cycle3 wrote 1 round, live rows={len(live)}")
    active3 = base.active_files(catalog, table)
    check(
        len(active3) == 16,
        f"expected 16 active data files after cycle3 writes, got "
        f"{len(active3)}: {active3}",
    )
    query_ids3 = pick_query_ids(live, [3, 75, 120, 205, 285, 340, 360])
    check_stale_proof(table, info.table_path, active2, active3, "cycle3-before-catchup")
    check_vector_count(catalog, table, live, "cycle3-before-catchup")
    check_vector_search(catalog, table, live, "cycle3-before-catchup", query_ids3)
    _, report = run_index_maintenance_once(table_id, "noncdc cycle3 retrain")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"cycle3 catch-up expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        active3,
        live,
        "cycle3-retrain",
        generation=3,
        cdc=False,
    )
    check_vector_fast_path(catalog, table, live, "cycle3-retrain", 3)
    check_vector_search(catalog, table, live, "cycle3-retrain", query_ids3)

    # Second data compaction: retire the compacted base plus every cycle write.
    before2, after2, _ = compact_and_clean(
        catalog,
        table,
        table_id,
        target=2,
        ports=NONCDC_COMPACT_2_PORTS,
        expected_before=16,
        label="noncdc compaction 2",
    )
    check_stale_proof(table, info.table_path, before2, after2, "before-catchup-2")
    check_vector_count(catalog, table, live, "before-catchup-2")
    check_vector_search(catalog, table, live, "before-catchup-2", query_ids3)
    _, report = run_index_maintenance_once(table_id, "noncdc after compaction 2")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"compaction 2 catch-up expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        after2,
        live,
        "compaction-2-rebuild",
        generation=4,
        cdc=False,
    )
    check_vector_fast_path(catalog, table, live, "compaction-2-rebuild", 3)
    check_vector_search(catalog, table, live, "compaction-2-rebuild", query_ids3)
    log("non-CDC scenario PASS")


# ---------------------------------------------------------------------------
# Scenario 2: CDC upsert/delete + vector maintenance + data compaction/cleanup
# ---------------------------------------------------------------------------
def scenario_cdc(catalog: LakeSoulCatalog) -> None:
    table = "vector_compaction_cdc_e2e"
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("body", pa.string()),
            pa.field("op", pa.string(), nullable=False),
            pa.field("vec", pa.list_(pa.float32(), DIM)),
        ]
    )
    log("=== scenario CDC: create vector-indexed 4-bucket CDC table ===")
    base.drop_table_if_exists(catalog, table)
    table_handle = catalog.create_table(
        table,
        path=vector_path(table),
        schema=schema,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={
            "file_format": "parquet",
            "use_cdc": "true",
            "lakesoul_cdc_change_column": "op",
        },
        vector_index=VECTOR_INDEX,
    )
    info = base.table_info(catalog, table)
    table_id = info.table_id
    live: dict[int, str] = {}

    def apply(rows: list[tuple[int, str, str]]) -> None:
        data = []
        for row_id, body, op in rows:
            if op == "delete":
                live.pop(row_id, None)
            else:
                live[row_id] = body
            data.append(
                {
                    "id": row_id,
                    "body": body,
                    "op": op,
                    "vec": vec_for(row_id, body),
                }
            )
        base.write_rows(table_handle, data, schema)

    # 4 CDC write rounds => 4 files per bucket (16 active files) before
    # compaction.  Initial visibility: 0..19 apple, 20..49 durian, 50..69
    # deleted, 70..159 base, 160..179 cherry, 180..199 elder.
    apply(
        [
            (row_id, f"base plain{row_id} group{row_id % 7}", "insert")
            for row_id in range(160)
        ]
    )
    apply(
        [
            (row_id, f"updated apple round1 group{row_id % 7}", "update")
            for row_id in range(40)
        ]
    )
    apply(
        [
            (row_id, f"deleted banana round1 group{row_id % 7}", "delete")
            for row_id in range(40, 70)
        ]
        + [
            (row_id, f"inserted cherry round1 group{row_id % 7}", "insert")
            for row_id in range(160, 180)
        ]
    )
    apply(
        [
            (row_id, f"updated durian round2 group{row_id % 7}", "update")
            for row_id in range(20, 50)
        ]
        + [
            (row_id, f"inserted elder round2 group{row_id % 7}", "insert")
            for row_id in range(180, 200)
        ]
    )
    log(f"CDC wrote 4 rounds, visible rows={len(live)}")
    check(len(live) == 180, f"CDC setup: expected 180 visible rows, got {len(live)}")

    active0 = base.active_files(catalog, table)
    check(
        len(active0) == 16,
        f"expected 16 active CDC data files before compaction, got "
        f"{len(active0)}: {active0}",
    )
    props = dict(catalog.table(table).properties)
    check(
        not property_flag(props, "vector_index_available"),
        "expected vector_index_available=false before the CDC initial build, "
        f"got {props.get('vector_index_available')!r}",
    )
    visibility_ids0 = [40, 50, 55, 60, 69, 70, 199, 200]
    deleted_body60 = "deleted banana round1 group4"
    query_ids = pick_query_ids(live, [40, 75, 105, 170, 199])
    check_vector_count(catalog, table, live, "before-initial-build")
    check_cdc_ids(catalog, table, live, "before-initial-build", visibility_ids0)
    check_deleted_vector(
        catalog, table, live, "before-initial-build", 60, deleted_body60
    )
    check_vector_search(catalog, table, live, "before-initial-build", query_ids)
    check_no_fast_path_plan(catalog, table, live, "before-initial-build", 75)

    _, report = run_index_maintenance_once(table_id, "cdc initial build")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"CDC initial build expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        active0,
        live,
        "initial",
        generation=1,
        cdc=True,
    )
    check(
        property_flag(dict(catalog.table(table).properties), "vector_index_available"),
        "expected vector_index_available=true after the CDC initial build",
    )
    check_vector_fast_path(catalog, table, live, "initial", 75)
    check_vector_search(catalog, table, live, "initial", query_ids)
    check_vector_count(catalog, table, live, "initial")
    check_cdc_ids(catalog, table, live, "initial", visibility_ids0)
    check_deleted_vector(catalog, table, live, "initial", 60, deleted_body60)

    # Data compaction/cleanup: stale CDC proof must still give exact results,
    # and catch-up must publish a CDC-aware proof for the compacted files.
    before1, after1, _ = compact_and_clean(
        catalog,
        table,
        table_id,
        target=1,
        ports=CDC_COMPACT_PORTS,
        expected_before=16,
        label="cdc compaction 1",
    )
    check_stale_proof(table, info.table_path, before1, after1, "before-catchup")
    check_vector_count(catalog, table, live, "before-catchup")
    check_cdc_ids(catalog, table, live, "before-catchup", visibility_ids0)
    check_deleted_vector(catalog, table, live, "before-catchup", 60, deleted_body60)
    check_vector_search(catalog, table, live, "before-catchup", query_ids)
    _, report = run_index_maintenance_once(table_id, "cdc after compaction")
    check(
        report["published"] == 4 and report["rebuilt"] == 4 and report["delta"] == 0,
        f"CDC compaction catch-up expected published=4 rebuilt=4 delta=0, got {report}",
    )
    check_vector_rebuild(
        table,
        info.table_path,
        after1,
        live,
        "compaction-rebuild",
        generation=2,
        cdc=True,
    )
    check_vector_fast_path(catalog, table, live, "compaction-rebuild", 75)
    check_vector_search(catalog, table, live, "compaction-rebuild", query_ids)
    check_vector_count(catalog, table, live, "compaction-rebuild")
    check_cdc_ids(catalog, table, live, "compaction-rebuild", visibility_ids0)
    check_deleted_vector(catalog, table, live, "compaction-rebuild", 60, deleted_body60)

    # Cycle 2: one CDC round mixing updates, deletes, inserts and resurrection.
    # Deleted ids must stay invisible; resurrected ids become searchable.
    apply(
        [
            (row_id, f"cycle2 updated kiwi group{row_id % 7}", "update")
            for row_id in range(70, 90)
        ]
        + [
            (row_id, f"cycle2 deleted lemon group{row_id % 7}", "delete")
            for row_id in range(90, 100)
        ]
        + [
            (row_id, f"cycle2 inserted lime group{row_id % 7}", "insert")
            for row_id in range(200, 220)
        ]
        + [
            (row_id, f"cycle2 resurrected mango group{row_id % 7}", "update")
            for row_id in range(50, 56)
        ]
    )
    log(f"cycle2 wrote 1 CDC round, visible rows={len(live)}")
    check(
        len(live) == 196, f"CDC cycle2 setup: expected 196 live rows, got {len(live)}"
    )
    active2 = base.active_files(catalog, table)
    check(
        len(active2) == 8,
        f"expected 8 active CDC data files after cycle2 write, got "
        f"{len(active2)}: {active2}",
    )
    visibility_ids1 = [50, 53, 55, 60, 70, 89, 90, 95, 99, 200, 210, 219]
    deleted_body95 = "cycle2 deleted lemon group4"
    query_ids2 = pick_query_ids(live, [40, 53, 75, 105, 170, 199, 210])
    check_stale_proof(table, info.table_path, after1, active2, "cycle2-before-catchup")
    check_vector_count(catalog, table, live, "cycle2-before-catchup")
    check_cdc_ids(catalog, table, live, "cycle2-before-catchup", visibility_ids1)
    check_deleted_vector(
        catalog, table, live, "cycle2-before-catchup", 95, deleted_body95
    )
    check_vector_search(catalog, table, live, "cycle2-before-catchup", query_ids2)
    _, report = run_index_maintenance_once(table_id, "cdc cycle2 delta")
    check(
        report["published"] == 4 and report["rebuilt"] == 0 and report["delta"] == 4,
        f"CDC cycle2 catch-up expected published=4 rebuilt=0 delta=4, got {report}",
    )
    check_vector_delta(
        table,
        info.table_path,
        active2,
        live,
        "cycle2-delta",
        generation=2,
        cdc=True,
    )
    check_vector_fast_path(catalog, table, live, "cycle2-delta", 75)
    check_vector_search(catalog, table, live, "cycle2-delta", query_ids2)
    check_vector_count(catalog, table, live, "cycle2-delta")
    check_cdc_ids(catalog, table, live, "cycle2-delta", visibility_ids1)
    check_deleted_vector(catalog, table, live, "cycle2-delta", 60, deleted_body60)
    check_deleted_vector(catalog, table, live, "cycle2-delta", 95, deleted_body95)
    log("CDC scenario PASS")


def main() -> None:
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    check(
        only in ("all", "noncdc", "cdc"),
        f"usage: {Path(sys.argv[0]).name} [all|noncdc|cdc]",
    )
    log(f"start run={base.RUN_ID} artifact={RUNDIR} warehouse={rc.WAREHOUSE}")
    if os.environ.get("E2E_RESET_META") == "1":
        log("resetting metadata database (E2E_RESET_META=1)")
        base.reset_metadata()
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
            scenario_non_cdc(catalog)
        if only in ("all", "cdc"):
            scenario_cdc(catalog)
        log("ALL PASS")
    finally:
        log("done")


if __name__ == "__main__":
    main()
