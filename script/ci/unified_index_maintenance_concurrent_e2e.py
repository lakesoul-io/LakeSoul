#!/usr/bin/env python3
"""Long-running unified `index_maintenance` + production data compaction e2e.

Unlike the staged one-shot scenarios, this runs the real long-lived roles
together: one `lakesoul index_maintenance` process (vector worker + deferred
text catch-up in the same process), `lakesoul worker`, and
`lakesoul background_maintenance`.  Queries are issued continuously while
compaction and cleanup replace and delete data files; every observation must
match the live row set.

This is also the deterministic CI regression for the r37 connection
lifecycle fix: the long-running runner is driven in global mode over a small
PostgreSQL pool while text and vector maintenance overlap in one process.
The scenario fails on any ``connection closed``/pool error in the process
logs, on warnings in the unified runner, on text/vector proof divergence, or
on compaction/cleanup not converging.  CI invokes it from
``.github/workflows/rust-compaction-clean-e2e.yml`` after the cleanup e2e::

    E2E_UNIFIED_GLOBAL=1 E2E_UNIFIED_POOL_SIZE=6 LAKESOUL_PG_POOL_SIZE=6 \
    E2E_HOLD_SECONDS=12 E2E_RESET_META=1 \
    E2E_ARTIFACT_DIR=<dir> E2E_S3_PREFIX=<prefix> \
    PYTHONPATH="$PWD/python/src" python/.venv/bin/python \
        script/ci/unified_index_maintenance_concurrent_e2e.py

Artifacts are ``unified.log``, ``worker.log`` and ``maintenance.log`` under
``E2E_ARTIFACT_DIR``; credentials and bucket come from ``RUSTFS_*`` /
``LAKESOUL_PG_*`` just like the staged script.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import text_compaction_e2e as base  # noqa: E402

rc = base.rc
RUNDIR = base.RUNDIR
log = base.log
fail = base.fail
check = base.check
DIM = 8


ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def vec_for(row_id: int, body: str) -> list[float]:
    """Deterministic normalized vector coupled to the current row body."""
    digest = hashlib.sha256(f"{row_id}:{body}".encode()).digest()
    values = [((byte / 255.0) * 2.0 - 1.0) for byte in digest[:DIM]]
    norm = math.sqrt(sum(value * value for value in values)) or 1.0
    return [value / norm for value in values]


def start_unified(table_id: str):
    # By default scope both index kinds to the table under test through the
    # same operator knob.  E2E_UNIFIED_GLOBAL=1 exercises the production
    # global long-running mode (no --table-id) on a clean metadata database.
    cmd = [rc.MAINTENANCE_BIN, "index_maintenance"]
    if os.environ.get("E2E_UNIFIED_GLOBAL") != "1":
        cmd.extend(["--table-id", table_id])
    # The child inherits the parent environment, so set the warehouse and the
    # optional small pool only around the spawn.
    previous_warehouse = os.environ.get("LAKESOUL_WAREHOUSE")
    os.environ["LAKESOUL_WAREHOUSE"] = rc.WAREHOUSE
    pool_size = os.environ.get("E2E_UNIFIED_POOL_SIZE")
    previous_pool = os.environ.get("LAKESOUL_PG_POOL_SIZE")
    if pool_size:
        os.environ["LAKESOUL_PG_POOL_SIZE"] = pool_size
    try:
        proc, handle = rc.start_process(cmd, "unified")
    finally:
        if previous_warehouse is None:
            os.environ.pop("LAKESOUL_WAREHOUSE", None)
        else:
            os.environ["LAKESOUL_WAREHOUSE"] = previous_warehouse
        if pool_size:
            if previous_pool is None:
                os.environ.pop("LAKESOUL_PG_POOL_SIZE", None)
            else:
                os.environ["LAKESOUL_PG_POOL_SIZE"] = previous_pool
    deadline = time.time() + 30
    while time.time() < deadline:
        if proc.poll() is not None:
            fail(
                f"unified index_maintenance exited rc={proc.returncode}: "
                f"{strip_ansi((RUNDIR / 'unified.log').read_text(errors='ignore'))[-1500:]}"
            )
        if "index maintenance runner started" in strip_ansi(
            (RUNDIR / "unified.log").read_text(errors="ignore")
        ):
            scope = (
                "global"
                if os.environ.get("E2E_UNIFIED_GLOBAL") == "1"
                else "table-scoped"
            )
            log(
                f"long-running unified index_maintenance started ({scope}; vector worker + "
                "text catch-up in one process)"
            )
            return proc, handle
        time.sleep(0.2)
    fail("unified index_maintenance did not start in time")


def vector_commits(table_path: str):
    """Latest non-superseded vector commit per shard and its covered data files."""
    root = table_path.removeprefix(f"s3://{rc.BUCKET}/").rstrip("/")
    prefix = f"{root}/_vector_index/"
    out = rc.psql(
        "select distinct on (s.shard_id) s.index_prefix, c.generation, c.version, "
        "c.covered_files::text from index_shard s join index_commit c "
        "on c.shard_id = s.shard_id "
        f"where s.kind = 'vector' and s.index_prefix like '{prefix}%' "
        "and c.superseded_at is null "
        "order by s.shard_id, c.generation desc, c.version desc;"
    )
    commits = []
    for line in out.splitlines():
        if not line.strip():
            continue
        prefix, gen, ver, covered = line.split("|", 3)
        commits.append(
            {
                "prefix": prefix,
                "generation": int(gen),
                "version": int(ver),
                "covered_files": json.loads(covered),
            }
        )
    return commits


def vector_covered_files(commits) -> set[str]:
    return {
        base.to_uri(item["path"])
        for commit in commits
        for item in (commit.get("covered_files") or [])
        if item.get("path")
    }


def expected_vector_ids(
    live: dict[int, str], query_id: int, top_k: int = 5
) -> list[int]:
    query = vec_for(query_id, live[query_id])
    scored = sorted(
        (
            (sum(a * b for a, b in zip(vec_for(row_id, body), query)), row_id)
            for row_id, body in live.items()
        ),
        reverse=True,
    )
    return [row_id for _, row_id in scored[:top_k]]


def check_vector_search(catalog, table, live, label):
    query_id = 3 if 3 in live else min(live)
    query = vec_for(query_id, live[query_id])
    expected = expected_vector_ids(live, query_id)
    got = (
        catalog.table(table)
        .search(query, column="vec", top_k=5, rerank="exact", nprobe=4)
        .column("id")
        .to_pylist()
    )
    check(
        got == expected,
        f"{label}: vector top-k mismatch: got={got} expected={expected}",
    )
    log(f"{label}: vector exact top-5 OK {got}")


def wait_vector_until(
    catalog, table, table_path, live, expect_active, label, timeout, services
):
    """Wait until every vector shard covers exactly the active data files."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for proc, name in services:
            if proc.poll() is not None:
                fail(f"{name} exited rc={proc.returncode}")
        active = set(base.active_files(catalog, table))
        commits = vector_commits(table_path)
        covered = vector_covered_files(commits)
        if len(active) == expect_active and len(commits) == 4 and covered == active:
            log(
                f"{label}: vector proof converged; active={len(active)} "
                f"vector_shards={len(commits)} covered={len(covered)}"
            )
            return commits
        time.sleep(0.15)
    fail(
        f"{label}: vector maintenance did not converge within {timeout}s "
        f"(active={base.active_files(catalog, table)}, commits={vector_commits(table_path)})"
    )


def check_exact(catalog, table, live, terms):
    count = base.query_count(catalog, table)
    check(count == len(live), f"live count {count} != {len(live)}")
    for term in terms:
        exp = base.expected_ids(live, term)
        got = base.query_text(catalog, table, term, limit=1000, by_score=False)
        check(sorted(got) == exp, f"term {term!r} ids {sorted(got)} != expected {exp}")


def poll_exact_until(catalog, table, live, terms, condition, label, timeout, services):
    """Issue exact-result queries on every tick until `condition()` is true."""
    deadline = time.time() + timeout
    ticks = 0
    while time.time() < deadline:
        for proc, name in services:
            if proc.poll() is not None:
                fail(f"{name} exited rc={proc.returncode}")
        condition_now = condition()
        try:
            check_exact(catalog, table, live, terms)
        except SystemExit:
            raise
        except Exception as error:  # noqa: BLE001
            fail(f"{label}: query failed during transition: {error}")
        ticks += 1
        if condition_now:
            log(
                f"{label}: transition done after {ticks} query ticks; results exact throughout"
            )
            return ticks
        time.sleep(0.08)
    fail(f"{label}: condition not met in {timeout}s")


def wait_fast_until(
    catalog, table, table_path, live, terms, expect_active, label, timeout, services
):
    """Wait for the unified text worker to converge to an index-only proof."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for proc, name in services:
            if proc.poll() is not None:
                fail(f"{name} exited rc={proc.returncode}")
        active = base.active_files(catalog, table)
        commits = base.text_commits(table_path)
        covered = base.split_data_files(commits)
        proof_ready = (
            len(active) == expect_active
            and len(commits) == 4
            and covered == set(active)
        )
        check_exact(catalog, table, live, terms)
        if proof_ready:
            got, err = base.run_with_stderr(
                lambda: base.query_text(
                    catalog, table, "apple", limit=1000, by_score=True
                )
            )
            if (
                sorted(got) == base.expected_ids(live, "apple")
                and "text_index_only candidates=" in err
            ):
                log(
                    f"{label}: converged after {timeout - (deadline - time.time()):.1f}s; active={len(active)} splits={sum(len(c['segments']) for c in commits)} fast=yes"
                )
                return commits
        time.sleep(0.15)
    fail(
        f"{label}: text maintenance did not converge to index-only within {timeout}s (active={base.active_files(catalog, table)}, commits={base.text_commits(table_path)})"
    )


def run(catalog):
    table = "unified_index_maintenance_concurrent_e2e"
    schema = base.pa.schema(
        [
            base.pa.field("id", base.pa.int64(), nullable=False),
            base.pa.field("body", base.pa.string()),
            base.pa.field("ts", base.pa.int64()),
            base.pa.field("vec", base.pa.list_(base.pa.float32(), DIM)),
        ]
    )
    log(
        "=== scenario concurrent: long-running unified maintenance + data compaction ==="
    )
    base.drop_table_if_exists(catalog, table)
    t = catalog.create_table(
        table,
        path=f"s3://{rc.BUCKET}/{rc.PREFIX}/default/{table}",
        schema=schema,
        namespace="default",
        primary_keys=["id"],
        hash_bucket_num=4,
        properties={"file_format": "parquet"},
        text_index=[{"column": "body", "tokenizer": "default", "gc_grace_seconds": 0}],
        vector_index=[
            {"column": "vec", "dim": DIM, "nlist": 4, "total_bits": 7, "metric": "IP"}
        ],
    )
    info = base.table_info(catalog, table)
    table_id = info.table_id
    live: dict[int, str] = {}

    def apply(rows):
        now_ms = int(time.time() * 1000)
        data = [
            {"id": i, "body": b, "ts": now_ms, "vec": vec_for(i, b)} for i, b in rows
        ]
        for i, b in rows:
            live[i] = b
        base.write_rows(t, data, schema)

    unified, h_unified = start_unified(table_id)
    services = [(unified, "unified index_maintenance")]
    try:
        # Write 4 rounds while the long-running unified worker is already up.
        apply([(i, f"base group{i % 11} item{i}") for i in range(160)])
        apply([(i, f"updated apple round1 group{i % 11}") for i in range(40)])
        apply(
            [(i, f"changed cherry round2 group{i % 11}") for i in range(20, 60)]
            + [(i, f"inserted banana round2 group{i % 11}") for i in range(160, 180)]
        )
        apply(
            [(i, f"final durian round3 group{i % 11}") for i in range(20)]
            + [(i, f"inserted fig round3 group{i % 11}") for i in range(180, 200)]
            + [(200, "")]
        )
        log(f"wrote 4 rounds, live rows={len(live)}")
        active0 = base.active_files(catalog, table)
        check(len(active0) == 16, f"expected 16 active files, got {len(active0)}")
        check_exact(
            catalog,
            table,
            live,
            ["apple", "cherry", "durian", "banana", "fig", "base", "group3"],
        )
        terms = ["apple", "cherry", "durian", "banana", "fig", "base", "group3"]
        wait_fast_until(
            catalog, table, info.table_path, live, terms, 16, "initial", 90, services
        )
        wait_vector_until(
            catalog, table, info.table_path, live, 16, "initial-vector", 90, services
        )
        check_vector_search(catalog, table, live, "initial-vector")

        base.seed_mirror(catalog, table)
        worker, h1, maintenance, h2 = base.start_worker_and_maintenance()
        services = [
            (unified, "unified index_maintenance"),
            (worker, "worker"),
            (maintenance, "background_maintenance"),
        ]
        try:
            # Poll exact queries while compaction commits and cleanup deletes
            # the 16 retired files.
            before = set(base.active_files(catalog, table))
            poll_terms = ["apple", "cherry", "group3", "base"]
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms,
                lambda: (
                    int(
                        rc.psql(
                            f"select count(*) from partition_info where table_id='{table_id}' and commit_op='CompactionCommit';"
                        )
                    )
                    >= 1
                ),
                "compaction-commit",
                90,
                services,
            )
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms,
                lambda: len(base.active_files(catalog, table)) == 4,
                "active-data-4",
                60,
                services,
            )
            after = base.active_files(catalog, table)
            retired = before - set(after)
            check(len(retired) == 16, f"expected 16 retired files, got {len(retired)}")
            store = rc.s3_store()
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms,
                lambda: (
                    all(
                        not rc.s3_exists(store, base.to_uri(p))
                        and not rc.s3_exists(store, base.to_uri(p) + ".blobref")
                        for p in retired
                    )
                    and int(
                        rc.psql("select count(*) from discard_compressed_file_info;")
                    )
                    == 0
                ),
                "cleanup",
                90,
                services,
            )
            log("cleanup done; queries stayed exact through compaction+cleanup")
            commits = wait_fast_until(
                catalog,
                table,
                info.table_path,
                live,
                terms,
                4,
                "after-compaction",
                90,
                services,
            )
            wait_vector_until(
                catalog,
                table,
                info.table_path,
                live,
                4,
                "after-compaction-vector",
                90,
                services,
            )
            base.check_queries(
                catalog,
                table,
                live,
                terms,
                "concurrent-after-compaction",
                expect_fast=True,
            )
            check_vector_search(catalog, table, live, "after-compaction-vector")

            # Second cycle: writes while the unified worker and data compactor
            # are both running; then another compaction/cleanup.
            apply(
                [(i, f"updated kiwi cycle2 group{i % 11}") for i in range(60, 90)]
                + [(i, f"inserted lime cycle2 group{i % 11}") for i in range(201, 221)]
            )
            apply(
                [(i, f"updated mango cycle2 group{i % 11}") for i in range(70, 100)]
                + [(i, f"inserted olive cycle2 group{i % 11}") for i in range(221, 241)]
            )
            live_terms = terms + ["kiwi", "lime", "mango", "olive"]
            log(f"cycle2 wrote 2 rounds, live rows={len(live)}")
            check_exact(catalog, table, live, live_terms)
            base.seed_mirror(catalog, table)
            before2 = set(base.active_files(catalog, table))
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms + ["kiwi", "mango"],
                lambda: (
                    int(
                        rc.psql(
                            f"select count(*) from partition_info where table_id='{table_id}' and commit_op='CompactionCommit';"
                        )
                    )
                    >= 2
                ),
                "cycle2-compaction-commit",
                90,
                services,
            )
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms + ["kiwi", "mango"],
                lambda: len(base.active_files(catalog, table)) == 4,
                "cycle2-active-data-4",
                60,
                services,
            )
            after2 = base.active_files(catalog, table)
            retired2 = before2 - set(after2)
            check(
                len(retired2) == 12,
                f"expected 12 retired files in cycle2, got {len(retired2)}",
            )
            poll_exact_until(
                catalog,
                table,
                live,
                poll_terms + ["kiwi", "mango"],
                lambda: (
                    all(
                        not rc.s3_exists(store, base.to_uri(p))
                        and not rc.s3_exists(store, base.to_uri(p) + ".blobref")
                        for p in retired2
                    )
                    and int(
                        rc.psql("select count(*) from discard_compressed_file_info;")
                    )
                    == 0
                ),
                "cycle2-cleanup",
                90,
                services,
            )
            commits2 = wait_fast_until(
                catalog,
                table,
                info.table_path,
                live,
                live_terms,
                4,
                "cycle2-after-compaction",
                90,
                services,
            )
            wait_vector_until(
                catalog,
                table,
                info.table_path,
                live,
                4,
                "cycle2-after-compaction-vector",
                90,
                services,
            )
            base.check_queries(
                catalog, table, live, live_terms, "concurrent-cycle2", expect_fast=True
            )
            check_vector_search(catalog, table, live, "cycle2-after-compaction-vector")
            check(
                not base.split_filenames(commits2) & base.split_filenames(commits),
                "cycle2 rebuild reused old split filenames",
            )
            log("concurrent scenario PASS")
            hold = float(os.environ.get("E2E_HOLD_SECONDS", "0"))
            if hold > 0:
                log(f"holding unified maintenance for {hold:.0f}s in steady state")
                time.sleep(hold)
        finally:
            rc.stop_process(maintenance)
            rc.stop_process(worker)
            # Stop the long-running unified worker only after compaction work
            # above has converged.
            rc.stop_process(unified)
    finally:
        if unified.poll() is None:
            rc.stop_process(unified)

    unified_log = strip_ansi((RUNDIR / "unified.log").read_text(errors="ignore"))
    bad = [
        line
        for line in unified_log.splitlines()
        if " ERROR " in line or " WARN " in line
    ]
    check(not bad, f"unified index_maintenance logged warnings/errors: {bad[:5]}")
    check(
        "built pending text index shards" in unified_log,
        "unified process did not report text catch-up",
    )
    check(
        "VECTOR_PUBLISHED_SHARDS" in unified_log and table_id in unified_log,
        "unified process did not report vector catch-up for the table",
    )
    log("unified process performed both text and vector maintenance")
    maint_log = strip_ansi((RUNDIR / "maintenance.log").read_text(errors="ignore"))
    bad = [line for line in maint_log.splitlines() if "ERROR" in line]
    check(not bad, f"background_maintenance logged errors: {bad[:5]}")
    # Connection-lifecycle regression (r37): a per-build runtime used to close
    # pooled connections after a text build, so the concurrent vector task in
    # the same process failed with `postgres error: connection closed`.  The
    # fix reuses GLOBAL_RUNTIME; any such failure must stay visible here.
    check_connection_errors()
    log("unified index_maintenance log clean; no separate text worker was started")


def check_connection_errors() -> None:
    """Fail if any process logged connection/pool failures."""
    patterns = (
        "connection closed",
        "postgres error",
        "postgresql error",
        "connection pool",
        "pool timed out",
        "timed out waiting for connection",
        "failed to get connection",
        "failed to borrow",
        "pool error",
        "connection reset",
    )
    for name in ("unified", "maintenance", "worker"):
        text = strip_ansi((RUNDIR / f"{name}.log").read_text(errors="ignore"))
        hits = [
            line
            for line in text.splitlines()
            if any(pattern in line.lower() for pattern in patterns)
        ]
        check(not hits, f"{name}.log logged connection/pool errors: {hits[:5]}")
        if name != "worker":
            continue
        bad = [line for line in text.splitlines() if " ERROR " in line]
        check(not bad, f"{name}.log logged errors: {bad[:5]}")
    log(
        "connection lifecycle clean: no connection closed / pool errors in process logs"
    )


def main():
    if len(sys.argv) != 1:
        raise SystemExit(
            "usage: unified_index_maintenance_concurrent_e2e.py "
            "(no positional arguments)"
        )
    log(
        f"start concurrent run={base.RUN_ID} artifact={RUNDIR} warehouse={rc.WAREHOUSE}"
    )
    if os.environ.get("E2E_RESET_META") == "1":
        log("resetting metadata database (E2E_RESET_META=1)")
        base.reset_metadata()
    rc.psql(
        "insert into namespace(namespace, properties, comment) "
        "values ('lakesoul_meta', '{}', '') on conflict (namespace) do nothing;"
    )
    catalog = base.LakeSoulCatalog(
        pg_url=rc.PG_URL,
        pg_username=rc.PG_USER,
        pg_password=rc.PG_PASS,
        namespace="default",
        object_store_options=rc.S3_OPTIONS,
        warehouse_prefix=f"s3://{rc.BUCKET}",
    )
    rc._mirror_tables = rc.create_mirror_tables(catalog)
    run(catalog)
    log("ALL PASS")


if __name__ == "__main__":
    main()
