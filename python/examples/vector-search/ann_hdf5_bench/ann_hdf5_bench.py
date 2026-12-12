#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Upsert and compaction (rebuild) benchmark on ann-benchmarks HDF5 datasets.

For each dataset and each parameter group the script:

1. creates a fresh LakeSoul table with an IVF+RaBitQ index and loads a random
   base sample in batches (inline index maintenance included in the write),
2. measures search latency and recall@10 against a local brute-force baseline,
3. runs overwrite+append upsert batches and measures the write latency,
4. times ``table.rebuild_vector_index()`` as the compaction/rebuild step and
   re-measures latency and recall,
5. drops the table and deletes its data directory before the next group.

Usage (from the repo root, conda env `lakesoul`):
  PYTHONPATH=python/src python python/examples/vector-search/ann_hdf5_bench/ann_hdf5_bench.py --dataset all

Results go to ``ann_hdf5_bench/results/`` (one JSON per run + SUMMARY.md).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[4]
RESULT_DIR = Path(__file__).resolve().parent / "results"
DATA_DIR = Path("/home/zhibin/ann-benchmarks")
WORK_ROOT = Path("/tmp/lakesoul-ann-bench")

DATASETS = {
    # name: (hdf5 file, metric, normalize for angular datasets)
    "gist": ("gist-960-euclidean.hdf5", "L2", False),
    # Angular datasets: vectors are unit-normalised and the index uses IP, so
    # the inner product equals cosine similarity, which is the anglic
    # objective ann-benchmarks reports.
    "deep": ("deep-image-96-angular.hdf5", "IP", True),
    "glove": ("glove-200-angular.hdf5", "IP", True),
}

GROUPS = {
    "small": {"nlist": 64, "nprobe": 8},
    "large": {"nlist": 256, "nprobe": 16},
}

DEFAULT_BASE = 50_000
DEFAULT_BATCH = 2_000
DEFAULT_ROUNDS = 5
DEFAULT_QUERIES = 200


def pg_env() -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault(
        "LAKESOUL_PG_URL",
        "jdbc:postgresql://127.0.0.1:32782/lakesoul_tutorial?stringtype=unspecified",
    )
    env.setdefault("LAKESOUL_PG_USERNAME", "lakesoul_test")
    if "LAKESOUL_PG_PASSWORD" not in env:
        script = Path.home() / "lakesoul-tutorial-env.sh"
        if script.is_file():
            for line in script.read_text().splitlines():
                line = line.strip().removeprefix("export ").strip()
                if line.startswith("LAKESOUL_PG_PASSWORD="):
                    env["LAKESOUL_PG_PASSWORD"] = (
                        line.split("=", 1)[1].strip().strip("'\"")
                    )
    env.setdefault("LAKESOUL_CACHE", "0")
    return env


def load_dataset(name: str, base_size: int, queries: int, seed: int = 7):
    import h5py

    hdf5, metric, normalize = DATASETS[name]
    with h5py.File(DATA_DIR / hdf5, "r") as f:
        train = f["train"]
        dim = int(train.shape[1])
        rng = np.random.default_rng(seed)
        idx = np.sort(rng.choice(train.shape[0], size=base_size, replace=False))
        base = np.asarray(train[idx], dtype=np.float32)
        query = np.asarray(f["test"][:queries], dtype=np.float32)
    if normalize:
        base /= np.maximum(np.linalg.norm(base, axis=1, keepdims=True), 1e-12)
        query /= np.maximum(np.linalg.norm(query, axis=1, keepdims=True), 1e-12)
    return np.ascontiguousarray(base), np.ascontiguousarray(query), dim, metric


def make_batch(ids, vectors, vector_type, schema):
    import pyarrow as pa

    return pa.record_batch(
        [pa.array(ids, type=pa.int64()), pa.array(vectors.tolist(), type=vector_type)],
        schema=schema,
    )


def current_rss_mb():
    """Current resident set size of this process, in MiB."""
    try:
        with open("/proc/self/statm") as handle:
            pages = int(handle.read().split()[1])
        return round(pages * os.sysconf("SC_PAGE_SIZE") / (1024.0 * 1024.0), 1)
    except (OSError, ValueError, IndexError):
        return None


def brute_force_topk_split(base, extras, queries, k):
    """Brute-force top-k over ``base`` plus appended rows, without stacking.

    ``base`` is the live row store (overwrites are applied in place), ``extras``
    is a list of ``(ids, vectors)`` arrays for appended rows.  Keeping the two
    apart avoids the full-dataset copies a ``{id: vector}`` dict and a stacked
    truth matrix would need.
    """
    base_len = len(base)
    extra_ids = (
        np.concatenate([ids for ids, _ in extras]) if extras else np.empty(0, np.int64)
    )
    out = []
    for query in queries:
        dist = np.empty(base_len + len(extra_ids), dtype=np.float32)
        for start in range(0, base_len, 20_000):
            chunk = base[start : start + 20_000]
            dist[start : start + len(chunk)] = np.sum(
                (chunk - query[None, :]) ** 2, axis=1
            )
        offset = base_len
        for _, vectors in extras:
            dist[offset : offset + len(vectors)] = np.sum(
                (vectors - query[None, :]) ** 2, axis=1
            )
            offset += len(vectors)
        top = np.argpartition(dist, k)[:k]
        top = top[np.argsort(dist[top])]
        out.append(
            [
                int(row) if row < base_len else int(extra_ids[row - base_len])
                for row in top
            ]
        )
    return out


def directory_size(root):
    """Total bytes below *root* (0 when it does not exist yet)."""
    total = 0
    try:
        for path in root.rglob("*"):
            try:
                if path.is_file():
                    total += path.stat().st_size
            except OSError:
                continue
    except OSError:
        return 0
    return total


def percentile(values, q):
    if not values:
        return None
    return float(np.percentile(np.asarray(values, dtype=np.float64), q))


def brute_force_topk(ids, vectors, queries, k):
    out = []
    for q in queries:
        distances = []
        for start in range(0, len(ids), 20_000):
            chunk = vectors[start : start + 20_000]
            distances.append(np.sum((chunk - q[None, :]) ** 2, axis=1))
        dist = np.concatenate(distances)
        top = np.argsort(dist)[:k]
        out.append([ids[int(i)] for i in top])
    return out


def run_group(name, group, base, query, dim, metric, args, env, out_dir):
    import pyarrow as pa
    from lakesoul import LakeSoulCatalog

    resolved_metric = args.metric if args.metric != "auto" else metric
    tag = f"{name}-{group}-{resolved_metric}-{int(time.time())}"
    table_name = f"ann_bench_{name}_{group}_{resolved_metric.lower()}"
    table_root = WORK_ROOT / tag
    vector_type = pa.list_(pa.field("item", pa.float32()), dim)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("vec", vector_type, nullable=False),
        ]
    )

    catalog = LakeSoulCatalog.from_env(namespace="default")
    result = {
        "dataset": name,
        "group": group,
        "nlist": args.nlist,
        "nprobe": args.nprobe,
        "base_size": int(len(base)),
        "batch": args.batch,
        "rounds": args.rounds,
        "dim": dim,
        "metric": resolved_metric,
        "filesystem": "local",
    }
    table = None
    try:
        catalog.drop_table(table_name, if_exists=True)
        shutil.rmtree(table_root, ignore_errors=True)
        table_root.mkdir(parents=True, exist_ok=True)

        started = time.perf_counter()
        properties = (
            {"vector_index_maintenance": "deferred"}
            if args.deferred_maintenance
            else None
        )
        table = catalog.create_table(
            table_name,
            path=str(table_root),
            schema=schema,
            primary_keys=["id"],
            properties=properties,
            vector_index=[
                {
                    "column": "vec",
                    "dim": dim,
                    "nlist": args.nlist,
                    "total_bits": 7,
                    "metric": resolved_metric,
                }
            ],
        )
        result["create_table_ms"] = round((time.perf_counter() - started) * 1000.0, 1)

        load_ms = []
        for start in range(0, len(base), args.batch):
            end = min(start + args.batch, len(base))
            t0 = time.perf_counter()
            table.write_arrow(
                make_batch(
                    list(range(start, end)), base[start:end], vector_type, schema
                )
            )
            load_ms.append((time.perf_counter() - t0) * 1000.0)
        # Automatic vector index maintenance runs asynchronously after a
        # commit; give it time to catch up so this measurement reflects the
        # maintained index instead of the first commit's index plus exact
        # fallback scans.
        deferred_maintenance_ms = None
        if args.deferred_maintenance:
            started = time.perf_counter()
            table.rebuild_vector_index()
            deferred_maintenance_ms = round((time.perf_counter() - started) * 1000.0, 1)
        if args.settle_seconds > 0:
            time.sleep(args.settle_seconds)
        load_index_bytes = directory_size(table_root / "_vector_index")
        result["load"] = {
            "chunks": len(load_ms),
            "total_ms": round(sum(load_ms), 1),
            "p50_ms": round(percentile(load_ms, 50), 1),
            "p95_ms": round(percentile(load_ms, 95), 1),
            "rows_per_s": round(len(base) / (sum(load_ms) / 1000.0), 1),
            "chunk_ms": [round(ms, 1) for ms in load_ms],
            "index_bytes_after_load": load_index_bytes,
            "deferred_maintenance_ms": deferred_maintenance_ms,
        }

        session = catalog.session(reuse=False)
        # The harness keeps one live row store: overwrites mutate `base` in
        # place and appended rows live in `extras`, so measuring recall never
        # duplicates the (multi-GB) dataset.
        extras = []

        def refresh_truth():
            return brute_force_topk_split(base, extras, query, 10)

        def measure_search(label):
            # Search now fails loudly when the index has not been maintained
            # yet (instead of returning unordered rows). Under CPU load the
            # asynchronous post-write maintenance can lag behind the default
            # settle window, so wait a little longer and retry the phase.
            attempts = 0
            while True:
                try:
                    truth = refresh_truth()
                    lat = []
                    hits = 0
                    for i, q in enumerate(query):
                        t0 = time.perf_counter()
                        batch = table.search(
                            q,
                            column="vec",
                            top_k=10,
                            rerank="index",
                            nprobe=args.nprobe,
                            session=session,
                        )
                        lat.append((time.perf_counter() - t0) * 1000.0)
                        got = batch.column("id").to_pylist()
                        hits += len(set(got) & set(truth[i])) / 10.0
                    break
                except Exception as error:  # noqa: BLE001 - retry a slow maintenance
                    if attempts >= 3 or "vector index is unavailable" not in str(error):
                        raise
                    attempts += 1
                    print(
                        f"maintenance still running for {label}; "
                        f"retry {attempts}/3 in 10 s",
                        flush=True,
                    )
                    time.sleep(10)
            result[label] = {
                "queries": len(query),
                "settle_retries": attempts,
                "rss_mb": current_rss_mb(),
                "p50_ms": round(percentile(lat, 50), 2),
                "p95_ms": round(percentile(lat, 95), 2),
                "qps": round(len(query) / (sum(lat) / 1000.0), 2),
                "recall_at_10": round(hits / len(query), 3),
                "latency_ms": [round(ms, 2) for ms in lat],
            }

        measure_search("search_after_load")

        rng = np.random.default_rng(42)
        next_id = len(base)
        upserts = []
        for _ in range(args.rounds):
            overwrite = rng.choice(len(base), size=args.batch // 2, replace=False)
            append = rng.integers(0, len(base), size=args.batch - len(overwrite))
            ids = [int(i) for i in overwrite] + list(
                range(next_id, next_id + len(append))
            )
            next_id += len(append)
            vectors = np.vstack([base[overwrite], base[append]]).astype(np.float32)
            rng.shuffle(ids)
            rng.shuffle(vectors, axis=0)
            # Keep the mapping consistent: rebuild (id, vector) pairs explicitly.
            pairs = list(zip(ids, vectors))
            t0 = time.perf_counter()
            table.write_arrow(
                make_batch(
                    [p[0] for p in pairs],
                    np.stack([p[1] for p in pairs]),
                    vector_type,
                    schema,
                )
            )
            upserts.append((time.perf_counter() - t0) * 1000.0)
            new_ids = [row_id for row_id, _ in pairs if row_id >= len(base)]
            if new_ids:
                new_vectors = np.stack(
                    [vector for row_id, vector in pairs if row_id >= len(base)]
                ).astype(np.float32)
                extras.append((np.asarray(new_ids, dtype=np.int64), new_vectors))
            for row_id, vector in pairs:
                if row_id < len(base):
                    base[row_id] = vector
        result["upsert"] = {
            "rounds": args.rounds,
            "batch": args.batch,
            "p50_ms": round(percentile(upserts, 50), 1),
            "p95_ms": round(percentile(upserts, 95), 1),
            "total_ms": round(sum(upserts), 1),
            "rows_per_s": round(args.rounds * args.batch / (sum(upserts) / 1000.0), 1),
            "round_ms": [round(ms, 1) for ms in upserts],
        }
        measure_search("search_after_upserts")

        t0 = time.perf_counter()
        rebuild = table.rebuild_vector_index()
        rebuild_ms = (time.perf_counter() - t0) * 1000.0
        # A second compaction on the already-compacted shards measures the warm
        # repeat: a large gap means the first call paid for stale segment reads.
        t0 = time.perf_counter()
        rebuild_again = table.rebuild_vector_index()
        rebuild_again_ms = (time.perf_counter() - t0) * 1000.0
        gc_elapsed_ms = None
        gc_report = None
        gc_bytes_before = directory_size(table_root / "_vector_index")
        gc_error = None
        try:
            gc_started = time.perf_counter()
            gc_report = table.gc_vector_index_objects(
                grace_seconds=0.0, keep_generations=1
            )
            gc_elapsed_ms = round((time.perf_counter() - gc_started) * 1000.0, 1)
        except (AttributeError, TypeError):
            # Older wheels do not expose the index-generation GC yet.
            gc_report = None
        except Exception as error:  # noqa: BLE001 - best-effort maintenance
            # A concurrent reader pin can defer/deny the sweep; the run and the
            # index are still valid, so record it instead of failing.
            gc_report = None
            gc_error = f"{type(error).__name__}: {error}"
        result["rebuild"] = {
            "elapsed_ms": round(rebuild_ms, 1),
            "repeat_ms": round(rebuild_again_ms, 1),
            "gc_elapsed_ms": gc_elapsed_ms,
            "gc_report": gc_report,
            "gc_error": gc_error,
            "index_bytes_before_gc": gc_bytes_before,
            "index_bytes_after_gc": directory_size(table_root / "_vector_index"),
            "index_bytes_after_rebuild": directory_size(table_root / "_vector_index"),
            "summary": rebuild,
            "repeat_summary": rebuild_again,
        }
        measure_search("search_after_rebuild")
    finally:
        try:
            if table is not None:
                catalog.drop_table(table_name, if_exists=True)
        except Exception as exc:  # noqa: BLE001
            result.setdefault("cleanup_errors", []).append(f"drop_table: {exc}")
        shutil.rmtree(table_root, ignore_errors=True)
        shutil.rmtree(REPO_ROOT / "lakesoul_cache_dir", ignore_errors=True)
        try:
            import resource

            usage = resource.getrusage(resource.RUSAGE_SELF)
            result["process"] = {
                "cpu_user_s": round(usage.ru_utime, 2),
                "cpu_sys_s": round(usage.ru_stime, 2),
                "max_rss_mb": round(usage.ru_maxrss / 1024.0, 1),
                "rss_mb_now": current_rss_mb(),
            }
        except Exception:  # noqa: BLE001 - timings must never fail a run
            pass
        result["cleaned"] = True
        out_path = out_dir / f"{tag}.json"
        out_path.write_text(
            json.dumps(result, indent=2, ensure_ascii=False, default=str)
        )
        print(f"result: {out_path}", flush=True)
    return result


def write_summary(out_dir, meta):
    records = []
    for path in sorted(out_dir.glob("*.json")):
        try:
            records.append(json.loads(path.read_text()))
        except json.JSONDecodeError:
            continue
    order = {"gist": 0, "deep": 1, "glove": 2}
    records.sort(
        key=lambda r: (
            order.get(r.get("dataset"), 9),
            r.get("group", ""),
            r.get("metric") or "",
        )
    )
    lines = [
        "# ann-benchmarks upsert / compaction benchmark",
        "",
        f"- generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"- environment: {meta}",
        "- search: index rerank, top-10, serial latency; recall@10 vs local brute force",
        "- upsert: half overwrite + half append per batch; inline index maintenance included",
        "- compaction: `table.rebuild_vector_index()` full retrain + re-encode",
        "- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)",
        "",
        "| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in records:
        load = r.get("load") or {}
        up = r.get("upsert") or {}
        before = r.get("search_after_load") or {}
        middle = r.get("search_after_upserts") or {}
        after = r.get("search_after_rebuild") or {}
        lines.append(
            "| {d} | {g} | {dim} | {metric} | {base} | {nlist} | {nprobe} | {load} | {up50} | {upr} | {sp50} | {rec} | {sp50m} | {recm} | {rb} | {sp50b} | {recb} |".format(
                d=r["dataset"],
                g=r["group"],
                dim=r["dim"],
                metric=r.get("metric"),
                base=r["base_size"],
                nlist=r["nlist"],
                nprobe=r["nprobe"],
                load=load.get("rows_per_s"),
                up50=up.get("p50_ms"),
                upr=up.get("rows_per_s"),
                sp50=before.get("p50_ms"),
                rec=before.get("recall_at_10"),
                sp50m=middle.get("p50_ms"),
                recm=middle.get("recall_at_10"),
                rb=(r.get("rebuild") or {}).get("elapsed_ms"),
                sp50b=after.get("p50_ms"),
                recb=after.get("recall_at_10"),
            )
        )
    (out_dir / "SUMMARY.md").write_text("\n".join(lines) + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", default="all", choices=["all", *DATASETS.keys()])
    parser.add_argument("--group", default="both", choices=["both", *GROUPS.keys()])
    parser.add_argument("--base-size", type=int, default=DEFAULT_BASE)
    parser.add_argument("--batch", type=int, default=DEFAULT_BATCH)
    parser.add_argument("--rounds", type=int, default=DEFAULT_ROUNDS)
    parser.add_argument("--queries", type=int, default=DEFAULT_QUERIES)
    parser.add_argument("--metric", default="auto", choices=["auto", "IP", "L2"])
    parser.add_argument("--nlist", type=int, default=None)
    parser.add_argument("--nprobe", type=int, default=None)
    parser.add_argument(
        "--settle-seconds",
        type=float,
        default=5.0,
        help="wait for the asynchronous automatic index maintenance after the load",
    )
    parser.add_argument(
        "--deferred-maintenance",
        action="store_true",
        help="write with vector_index_maintenance=deferred and run one "
        "explicit maintenance pass after the load (measures the schedule-"
        "maintenance-outside-the-write-path cost instead of per-commit upkeep)",
    )
    parser.add_argument("--out-dir", default=str(RESULT_DIR))
    args = parser.parse_args(argv)

    if (args.nlist is None) != (args.nprobe is None):
        parser.error("--nlist and --nprobe must be given together")
    if args.nlist is not None:
        groups = {"custom": {"nlist": args.nlist, "nprobe": args.nprobe}}
    else:
        groups = GROUPS if args.group == "both" else {args.group: GROUPS[args.group]}

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    env = pg_env()
    os.environ.update(env)
    os.environ["LAKESOUL_CACHE"] = "0"

    datasets = list(DATASETS) if args.dataset == "all" else [args.dataset]
    results = []
    meta = (
        f"local filesystem + PostgreSQL {env.get('LAKESOUL_PG_URL')}, "
        f"loadavg {os.getloadavg()[0]:.2f}, base={args.base_size}, "
        f"batch={args.batch}, rounds={args.rounds}, queries={args.queries}"
    )
    for name in datasets:
        print(f"=== loading {name} ===", flush=True)
        base, query, dim, metric = load_dataset(name, args.base_size, args.queries)
        print(
            f"loaded base={base.shape} query={query.shape} dim={dim} metric={metric}",
            flush=True,
        )
        for gname, cfg in groups.items():
            args.nlist = cfg["nlist"]
            args.nprobe = cfg["nprobe"]
            print(
                f"--- {name}/{gname}: nlist={args.nlist} nprobe={args.nprobe} ---",
                flush=True,
            )
            result = run_group(
                name, gname, base, query, dim, metric, args, env, out_dir
            )
            results.append(result)
            print(
                json.dumps(
                    {
                        "load": result.get("load"),
                        "upsert": result.get("upsert"),
                        "search_after_load": result.get("search_after_load"),
                        "rebuild": result.get("rebuild"),
                        "search_after_rebuild": result.get("search_after_rebuild"),
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
            write_summary(out_dir, meta)
    write_summary(out_dir, meta)
    print(f"SUMMARY: {out_dir / 'SUMMARY.md'}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
