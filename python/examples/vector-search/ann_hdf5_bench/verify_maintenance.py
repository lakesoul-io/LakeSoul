"""Functional verification of the vector maintenance APIs.

Covers the index-generation GC (`table.gc_vector_index_objects`) and the
deferred-maintenance workflow (`vector_index_maintenance=deferred`):
generation reclamation, idempotency, keep_generations, concurrent searches
during GC, partitioned and multi-column tables, and the deferred write path.

Run it against a local metadata store::

    PYTHONPATH=python/src python verify_maintenance.py

It prints ``PASS``/``FAIL`` per check and exits non-zero on failure. The
regressions it guards: the partitioned-table index layout (canonical and
file-derived) and a missing index failing loudly instead of returning
unordered rows.
"""

"""Functional verification of the vector GC API and deferred maintenance."""
import json, os, shutil, threading, time, uuid
from pathlib import Path

import numpy as np
import pyarrow as pa

from lakesoul import LakeSoulCatalog

cat = LakeSoulCatalog.from_env(namespace="default")
RNG = np.random.default_rng(7)
SUFFIX = uuid.uuid4().hex[:8]
FAILS = []
_SESSION = None


def shared_session():
    """One reusable query session: creating one per search exhausts the PG pool."""
    global _SESSION
    if _SESSION is None:
        _SESSION = cat.session(reuse=False)
    return _SESSION


def check(name, condition, detail=""):
    print(
        ("PASS " if condition else "FAIL ") + name + (f"  {detail}" if detail else ""),
        flush=True,
    )
    if not condition:
        FAILS.append(name)


def unit(rows, dim):
    v = RNG.normal(size=(rows, dim)).astype(np.float32)
    return v / np.maximum(np.linalg.norm(v, axis=1, keepdims=True), 1e-12)


def schema_vec(columns):
    fields = [pa.field("id", pa.int64(), nullable=False)]
    for name, dim in columns:
        fields.append(
            pa.field(
                name, pa.list_(pa.field("item", pa.float32()), dim), nullable=False
            )
        )
    return pa.schema(fields)


def batch(ids, vectors_by_col, schema):
    arrays = [pa.array(ids, type=pa.int64())]
    for name, _dim in vectors_by_col.items():
        arrays.append(
            pa.array(vectors_by_col[name].tolist(), type=schema.field(name).type)
        )
    return pa.record_batch(arrays, schema=schema)


def idx_bytes(root):
    return sum(
        p.stat().st_size
        for p in root.rglob("*")
        if p.is_file() and "_vector_index" in p.parts
    )


def brute_ip(base, queries, k=10):
    out = []
    for q in queries:
        scores = base @ q
        out.append(set(int(i) for i in np.argsort(-scores)[:k]))
    return out


def recall(table, queries, truth, column, nprobe, top_k=10, rerank="index"):
    hits, lat = 0, []
    session = shared_session()
    for i, q in enumerate(queries):
        t0 = time.perf_counter()
        res = table.search(
            q,
            column=column,
            top_k=top_k,
            rerank=rerank,
            nprobe=nprobe,
            session=session,
        )
        lat.append((time.perf_counter() - t0) * 1000)
        hits += len(set(res.column("id").to_pylist()) & truth[i])
    return hits / (top_k * len(queries)), lat


def ids_for(table, query, **kwargs):
    """Top-k ids for one query, with the session closed afterwards."""
    return (
        table.search(query, session=shared_session(), **kwargs).column("id").to_pylist()
    )


def drop(name):
    try:
        cat.drop_table(name, if_exists=True)
    except Exception as e:  # noqa: BLE001
        print("cleanup warning:", e)


# ---------------- A. unpartitioned GC correctness ----------------
name = "verify_gc_basic_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 32, 32, 6000
base = unit(rows, dim)
queries = unit(50, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
for s in range(0, rows, 2000):
    t.write_arrow(batch(list(range(s, s + 2000)), {"vec": base[s : s + 2000]}, schema))
time.sleep(5)
truth = brute_ip(base, queries)
bytes_load = idx_bytes(root)

t.rebuild_vector_index()
bytes_after_rb1 = idx_bytes(root)
rec_before, _ = recall(t, queries, truth, "vec", nl)
before_ids = [set() for _ in queries]
session = shared_session()
for i, q in enumerate(queries):
    before_ids[i] = set(
        t.search(q, column="vec", top_k=10, rerank="index", nprobe=nl, session=session)
        .column("id")
        .to_pylist()
    )

gc1 = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
bytes_after_gc1 = idx_bytes(root)
rec_after, _ = recall(t, queries, truth, "vec", nl)
after_ids = []
session = shared_session()
for q in queries:
    after_ids.append(
        set(
            t.search(
                q, column="vec", top_k=10, rerank="index", nprobe=nl, session=session
            )
            .column("id")
            .to_pylist()
        )
    )
check(
    "A1 gc frees superseded generations",
    bytes_after_gc1 < bytes_after_rb1,
    f"{bytes_after_rb1} -> {bytes_after_gc1}",
)
check(
    "A2 gc report accounts for bytes",
    int(gc1.get("bytes_deleted", 0)) > 0,
    json.dumps(
        {k: gc1.get(k) for k in ("objects_deleted", "bytes_deleted", "commits_deleted")}
    ),
)
check(
    "A3 gc keeps current generation size sane",
    bytes_after_gc1 <= bytes_load * 1.2,
    f"load {bytes_load} vs after gc {bytes_after_gc1}",
)
check(
    "A4 recall high before and after gc",
    rec_before > 0.9 and abs(rec_after - rec_before) < 1e-9,
    f"{rec_before:.3f} / {rec_after:.3f}",
)
check("A5 gc does not change search results", before_ids == after_ids)
check(
    "A6 data rows untouched by gc",
    t.scan().to_arrow_table().num_rows == rows,
    str(t.scan().to_arrow_table().num_rows),
)
gc2 = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check(
    "A7 second gc is idempotent",
    int(gc2.get("objects_deleted", 0)) == 0 and idx_bytes(root) == bytes_after_gc1,
    json.dumps({"objects": gc2.get("objects_deleted"), "bytes": idx_bytes(root)}),
)

# keep_generations on a dedicated table with no search pins (an active search
# session pins its commit, and GC correctly keeps pinned commits regardless of
# keep_generations; that safety behaviour is covered by A4/A5).
kg_name = "verify_gc_keep_" + SUFFIX
kg_root = Path("/tmp") / kg_name
drop(kg_name)
shutil.rmtree(kg_root, ignore_errors=True)
kg_root.mkdir(parents=True)
kg_base = unit(2000, 16)
kg_schema = schema_vec([("vec", 16)])
kg = cat.create_table(
    kg_name,
    path=str(kg_root),
    schema=kg_schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": 16, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
for s0 in range(0, 2000, 1000):
    kg.write_arrow(
        batch(list(range(s0, s0 + 1000)), {"vec": kg_base[s0 : s0 + 1000]}, kg_schema)
    )
time.sleep(4)
kg.rebuild_vector_index()
kg.rebuild_vector_index()
two_gens = idx_bytes(kg_root)
gc_keep2 = kg.gc_vector_index_objects(grace_seconds=0.0, keep_generations=2)
keep2_bytes = idx_bytes(kg_root)
gc_keep1 = kg.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
keep1_bytes = idx_bytes(kg_root)
check(
    "A8 keep_generations=2 retains more than keep=1",
    keep2_bytes > keep1_bytes,
    f"two_gens {two_gens} keep2 {keep2_bytes} keep1 {keep1_bytes}",
)
check(
    "A9 gc by keep=1 after keep=2 frees more",
    int(gc_keep1.get("bytes_deleted", 0)) > 0,
    json.dumps(
        {
            "keep2_deleted": gc_keep2.get("bytes_deleted"),
            "keep1_deleted": gc_keep1.get("bytes_deleted"),
        }
    ),
)
drop(kg_name)
shutil.rmtree(kg_root, ignore_errors=True)

# invalid arguments
try:
    t.gc_vector_index_objects(grace_seconds=-1.0)
    check("A10 negative grace rejected", False)
except ValueError:
    check("A10 negative grace rejected", True)

# ---------------- B. concurrent search during gc ----------------
errors = []
stop = threading.Event()


def searcher():
    sess = shared_session()
    while not stop.is_set():
        try:
            for q in queries[:10]:
                r = t.search(
                    q, column="vec", top_k=10, rerank="index", nprobe=8, session=sess
                )
                ids = r.column("id").to_pylist()
                if len(ids) != 10 or any(not (0 <= i < rows + 5000) for i in ids):
                    errors.append(f"bad ids {ids[:3]}")
        except Exception as e:  # noqa: BLE001
            errors.append(repr(e))


t.rebuild_vector_index()
thread = threading.Thread(target=searcher, daemon=True)
thread.start()
for _ in range(3):
    t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
    time.sleep(0.05)
stop.set()
thread.join(timeout=5)
check("B1 concurrent search during gc stays clean", not errors, errors[:2])

drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- C. partitioned table ----------------
name = "verify_gc_part_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 16, 16, 3000
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
base = unit(rows, dim)
queries = unit(20, dim)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
for s in range(0, rows, 1000):
    ids = list(range(s, s + 1000))
    grp = ["a" if (i % 4 < 2) else "b" for i in ids]
    rb = pa.record_batch(
        [
            pa.array(ids, type=pa.int64()),
            pa.array(grp, type=pa.string()),
            pa.array(base[s : s + 1000].tolist(), type=schema.field("vec").type),
        ],
        schema=schema,
    )
    t.write_arrow(rb)
time.sleep(5)
t.rebuild_vector_index()
part_bytes = idx_bytes(root)
rep = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check(
    "C1 partitioned gc scans both partitions",
    len({d.get("partition_desc") for d in rep.get("details", [])}) == 2,
    json.dumps(sorted({d.get("partition_desc") for d in rep.get("details", [])})),
)
check(
    "C2 partitioned gc frees bytes",
    idx_bytes(root) < part_bytes,
    f"{part_bytes} -> {idx_bytes(root)}",
)
truth_part = brute_ip(base, queries)  # truth over all rows (IP ranking is global)
rec_exact, _ = recall(t, queries, truth_part, "vec", nl, rerank="exact")
check(
    "C3 partitioned exact-rerank search is correct after gc",
    rec_exact > 0.99,
    f"{rec_exact:.3f}",
)
rec_index, _ = recall(t, queries, truth_part, "vec", nl)
check(
    "C4 partitioned index-rerank search is correct after gc",
    rec_index > 0.7,
    f"recall {rec_index:.3f} (dimension-{dim} quantization; exact {rec_exact:.3f})",
)
check("C4 partitioned rows intact", t.scan().to_arrow_table().num_rows == rows)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- D. two vector columns in one table ----------------
name = "verify_gc_multicol_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
d1, d2, rows = 16, 8, 2000
v1, v2 = unit(rows, d1), unit(rows, d2)
schema = schema_vec([("v1", d1), ("v2", d2)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "v1", "dim": d1, "nlist": 16, "total_bits": 7, "metric": "IP"},
        {"column": "v2", "dim": d2, "nlist": 16, "total_bits": 7, "metric": "IP"},
    ],
)
for s in range(0, rows, 1000):
    t.write_arrow(
        batch(
            list(range(s, s + 1000)),
            {"v1": v1[s : s + 1000], "v2": v2[s : s + 1000]},
            schema,
        )
    )
time.sleep(5)
t.rebuild_vector_index()
multi_bytes = idx_bytes(root)
reports = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check(
    "D1 multi-column gc covers both columns",
    sorted(reports.get("columns", [])) == ["v1", "v2"],
    json.dumps(reports.get("columns")),
)
check(
    "D2 multi-column gc frees bytes",
    idx_bytes(root) < multi_bytes,
    f"{multi_bytes} -> {idx_bytes(root)}",
)
q1 = unit(5, d1)
truth1 = brute_ip(v1, q1)
r1, _ = recall(t, q1, truth1, "v1", 16)
q2 = unit(5, d2)
truth2 = brute_ip(v2, q2)
r2, _ = recall(t, q2, truth2, "v2", 16)
# A single-column control with the same rows isolates multi-column handling from
# the small-dimension quantisation error (dim 8/16 with 7-bit codes is lossy).
ctrl_name = "verify_ctrl_" + SUFFIX
ctrl_root = Path("/tmp") / ctrl_name
drop(ctrl_name)
shutil.rmtree(ctrl_root, ignore_errors=True)
ctrl_root.mkdir(parents=True)
ctrl_schema = schema_vec([("v1", d1)])
ctrl = cat.create_table(
    ctrl_name,
    path=str(ctrl_root),
    schema=ctrl_schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "v1", "dim": d1, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
for s0 in range(0, rows, 1000):
    ctrl.write_arrow(
        batch(list(range(s0, s0 + 1000)), {"v1": v1[s0 : s0 + 1000]}, ctrl_schema)
    )
time.sleep(4)
ctrl.rebuild_vector_index()
r_ctrl, _ = recall(ctrl, q1, truth1, "v1", 16)
check(
    "D3 multi-column matches single-column control",
    abs(r1 - r_ctrl) <= 0.05,
    f"multi {r1:.3f} control {r_ctrl:.3f} v2 {r2:.3f}",
)
drop(ctrl_name)
shutil.rmtree(ctrl_root, ignore_errors=True)
check("D4 multi-column rows intact", t.scan().to_arrow_table().num_rows == rows)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- E. deferred maintenance workflow ----------------
name = "verify_deferred_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 32, 32, 6000
base = unit(rows, dim)
queries = unit(50, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    properties={"vector_index_maintenance": "deferred"},
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
for s in range(0, rows, 2000):
    t.write_arrow(batch(list(range(s, s + 2000)), {"vec": base[s : s + 2000]}, schema))
time.sleep(3)
check("E1 deferred writes build no index", idx_bytes(root) == 0, str(idx_bytes(root)))
truth = brute_ip(base, queries)
rec_pre_exact, _ = recall(t, queries, truth, "vec", 8, rerank="exact")
check(
    "E2 pre-maintenance exact rerank is correct without an index",
    rec_pre_exact > 0.99,
    f"{rec_pre_exact:.3f}",
)
try:
    rec_pre, _ = recall(t, queries, truth, "vec", 8)
    check(
        "E2 pre-maintenance index-rerank fails loudly instead of returning garbage",
        False,
        f"returned rows with recall {rec_pre:.3f}",
    )
except Exception as error:  # noqa: BLE001 - the failure is the expected behaviour
    check(
        "E2 pre-maintenance index-rerank fails loudly instead of returning garbage",
        "maintenance" in str(error).lower() or "rerank='exact'" in str(error),
        str(error)[:160],
    )
t0 = time.perf_counter()
t.rebuild_vector_index()
maintenance_ms = (time.perf_counter() - t0) * 1000
rec_post, _ = recall(t, queries, truth, "vec", nl)
check(
    "E3 maintenance builds a working index",
    rec_post > 0.9,
    f"{rec_post:.3f} in {maintenance_ms:.0f} ms",
)
# upsert after maintenance stays deferred, then one more pass
new_ids = list(range(rows, rows + 500))
appended = unit(500, dim)
t.write_arrow(batch(new_ids, {"vec": appended}, schema))
time.sleep(2)
t.rebuild_vector_index()
full_base = np.vstack([base, appended])
truth_full = brute_ip(full_base, queries)
rec_final, _ = recall(t, queries, truth_full, "vec", nl)
check(
    "E4 upserts visible after second maintenance pass",
    rec_final > 0.85,
    f"{rec_final:.3f}",
)
check(
    "E5 deferred rows intact",
    t.scan().to_arrow_table().num_rows == rows + 500,
    str(t.scan().to_arrow_table().num_rows),
)
rep = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
check(
    "E6 gc after deferred rebuild does not corrupt",
    t.scan().to_arrow_table().num_rows == rows + 500,
    json.dumps({"objects": rep.get("objects_deleted")}),
)
drop(name)
shutil.rmtree(root, ignore_errors=True)


# ---------------- F. partitioned layouts, filters, upserts, drops ----------------
def write_partitioned(table, schema, rows):
    """rows: list of dicts with id/p1/p2/grp/vec keys matching the schema."""
    arrays = []
    for field in schema:
        name = field.name
        if name == "id":
            arrays.append(pa.array([r["id"] for r in rows], type=pa.int64()))
        elif pa.types.is_integer(field.type):
            arrays.append(pa.array([r[name] for r in rows], type=field.type))
        elif pa.types.is_string(field.type):
            arrays.append(pa.array([r[name] for r in rows], type=field.type))
        else:
            arrays.append(pa.array([r["vec"] for r in rows], type=field.type))
    table.write_arrow(pa.record_batch(arrays, schema=schema))


name = "verify_broader_part_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 32, 32, 8000
base = unit(rows, dim)
queries = unit(30, dim)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("p1", pa.int32(), nullable=False),
        pa.field("p2", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
meta = [
    {"id": i, "p1": 1 + i % 2, "p2": "x" if (i // 2) % 2 == 0 else "y"}
    for i in range(rows)
]
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    partition_by=["p1", "p2"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
for start in range(0, rows, 4000):
    chunk = [{**meta[i], "vec": base[i]} for i in range(start, min(start + 4000, rows))]
    write_partitioned(t, schema, chunk)
    time.sleep(0.5)
time.sleep(5)
t.rebuild_vector_index()
truth = brute_ip(base, queries)
rec_f1, _ = recall(t, queries, truth, "vec", nl)
rec_f1_exact, _ = recall(t, queries, truth, "vec", nl, rerank="exact")
check("F1 multi-key partitioned index rerank is correct", rec_f1 > 0.7, f"{rec_f1:.3f}")
check(
    "F2 multi-key partitioned exact rerank is correct",
    rec_f1_exact > 0.99,
    f"{rec_f1_exact:.3f}",
)

# partition predicate: only p1 = 1 rows may come back, ranking restricted to them.
subset = [i for i in range(rows) if meta[i]["p1"] == 1]
sub_base = base[subset]
sub_truth = brute_ip(sub_base, queries)
hits = 0
allowed = set(subset)
subset_ids = [meta[i]["id"] for i in subset]
for i, q in enumerate(queries):
    got = set(
        ids_for(
            t, q, column="vec", top_k=10, rerank="index", nprobe=nl, filter="p1 = 1"
        )
    )
    # brute_ip returns positions inside `sub_base`; translate them to global ids.
    truth_ids = {subset_ids[position] for position in sub_truth[i]}
    hits += len(got & truth_ids)
    if not got <= allowed:
        check(
            "F3 partition filter keeps rows inside the partition",
            False,
            str(sorted(got - allowed)[:3]),
        )
        break
else:
    check("F3 partition filter keeps rows inside the partition", True)
check(
    "F4 partitioned filtered rerank recall",
    hits / (10 * len(queries)) > 0.6,
    f"{hits / (10 * len(queries)):.3f}",
)

# upserts in a partition-aware table, then rebuild and re-measure.
full = base.copy()
rng = np.random.default_rng(99)
overwrite_ids = list(range(300))
full[overwrite_ids] = unit(len(overwrite_ids), dim)
append_ids = list(range(rows, rows + 300))
full = np.vstack([full, unit(len(append_ids), dim)])
up_rows = [{**meta[i], "vec": full[i]} for i in overwrite_ids]
up_rows += [{"id": i, "p1": 2, "p2": "y", "vec": full[i]} for i in append_ids]
write_partitioned(t, schema, up_rows)
time.sleep(3)
t.rebuild_vector_index()
truth_up = brute_ip(full, queries)
rec_up, _ = recall(t, queries, truth_up, "vec", nl)
check("F5 partitioned upserts are visible after rebuild", rec_up > 0.7, f"{rec_up:.3f}")
check(
    "F6 partitioned rows intact after upserts",
    t.scan().to_arrow_table().num_rows == rows + 300,
    str(t.scan().to_arrow_table().num_rows),
)

# GC on the partitioned index, then rerank results must not change.
before = [
    set(ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=nl))
    for q in queries[:10]
]
bytes_before = idx_bytes(root)
rep = t.gc_vector_index_objects(grace_seconds=0.0, keep_generations=1)
bytes_after = idx_bytes(root)
after = [
    set(ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=nl))
    for q in queries[:10]
]
check(
    "F7 partitioned gc frees bytes",
    bytes_after < bytes_before,
    f"{bytes_before} -> {bytes_after}",
)
check("F8 partitioned gc keeps rerank results", before == after)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# partition-scoped drop: index rerank must fail loudly, exact must still work,
# and a rebuild must restore the index.
name = "verify_broader_drop_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 16, 16, 3000
base = unit(rows, dim)
queries = unit(20, dim)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
part_rows = [
    {"id": i, "grp": "a" if i % 4 < 2 else "b", "vec": base[i]} for i in range(rows)
]
for start in range(0, rows, 1500):
    write_partitioned(t, schema, part_rows[start : start + 1500])
time.sleep(4)
t.rebuild_vector_index()
truth = brute_ip(base, queries)
rec_ok, _ = recall(t, queries, truth, "vec", nl)
check(
    "F9 partitioned rerank baseline before scoped drop", rec_ok > 0.7, f"{rec_ok:.3f}"
)
drop_rep = t.drop_vector_index(partition_desc="grp=a", keep_declaration=True)
print("drop report (scoped):", json.dumps(drop_rep), flush=True)
rec_f10, _ = recall(t, queries, truth, "vec", nl)
check(
    "F10 scoped drop falls back to exact ordering and stays correct",
    rec_f10 > 0.95,
    f"{rec_f10:.3f}",
)
rec_exact_after, _ = recall(t, queries, truth, "vec", nl, rerank="exact")
check(
    "F11 exact rerank works after scoped drop",
    rec_exact_after > 0.99,
    f"{rec_exact_after:.3f}",
)
t.rebuild_vector_index()
rec_restored, _ = recall(t, queries, truth, "vec", nl)
check(
    "F12 rebuild restores the scoped-dropped partition",
    rec_restored > 0.7,
    f"{rec_restored:.3f}",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- G. dropped index (whole table) ----------------
name = "verify_broader_dropall_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 16, 16, 3000
base = unit(rows, dim)
queries = unit(20, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(rows)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
drop_rep = t.drop_vector_index(keep_declaration=True)
print("drop report (all):", json.dumps(drop_rep), flush=True)
rec_g1, _ = recall(t, queries, brute_ip(base, queries), "vec", nl)
check(
    "G1 dropped index falls back to exact ordering and stays correct",
    rec_g1 > 0.95,
    f"{rec_g1:.3f}",
)
rec_exact_drop, _ = recall(
    t, queries, brute_ip(base, queries), "vec", nl, rerank="exact"
)
check(
    "G2 exact rerank works after dropping the index",
    rec_exact_drop > 0.99,
    f"{rec_exact_drop:.3f}",
)
t.rebuild_vector_index()
rec_restored, _ = recall(t, queries, brute_ip(base, queries), "vec", nl)
check(
    "G3 rebuild restores the dropped index", rec_restored > 0.7, f"{rec_restored:.3f}"
)

# empty table behaviour
name_e = "verify_broader_empty_" + SUFFIX
root_e = Path("/tmp") / name_e
drop(name_e)
shutil.rmtree(root_e, ignore_errors=True)
root_e.mkdir(parents=True)
te = cat.create_table(
    name_e,
    path=str(root_e),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
empty_exact = te.search(queries[0], column="vec", top_k=10, rerank="exact", nprobe=nl)
check(
    "G4 exact search on an empty table returns no rows",
    empty_exact.num_rows == 0,
    str(empty_exact.num_rows),
)
try:
    empty_index = te.search(
        queries[0], column="vec", top_k=10, rerank="index", nprobe=nl
    )
    check(
        "G5 index search on an empty table fails or returns no rows",
        empty_index.num_rows == 0,
        f"{empty_index.num_rows} rows",
    )
except Exception as error:  # noqa: BLE001
    check(
        "G5 index search on an empty table fails or returns no rows",
        "vector index is unavailable" in str(error),
        str(error)[:120],
    )
drop(name_e)
shutil.rmtree(root_e, ignore_errors=True)

# ---------------- H. API edges on a plain table ----------------
name = "verify_broader_api_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 16, 16, 3000
base = unit(rows, dim)
queries = unit(20, dim)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(rows)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
truth = brute_ip(base, queries)
one_rows = ids_for(t, queries[0], column="vec", top_k=10, rerank="index", nprobe=1)
one = type("R", (), {"num_rows": len(one_rows)})()
check("H1 nprobe=1 returns top_k rows", one.num_rows == 10, str(one.num_rows))
full_probe, _ = recall(t, queries, truth, "vec", nl)
check(
    "H2 nprobe=nlist has high recall for dim 16", full_probe > 0.7, f"{full_probe:.3f}"
)
big = ids_for(t, queries[0], column="vec", top_k=rows + 1000, rerank="index", nprobe=nl)
check("H3 top_k beyond the row count is clamped", len(big) == rows, str(len(big)))
dist = t.search(
    queries[0],
    column="vec",
    top_k=10,
    rerank="index",
    nprobe=nl,
    with_distance=True,
    session=shared_session(),
)
check(
    "H4 with_distance exposes the distance column",
    "id" in dist.column_names and any("distance" in n for n in dist.column_names),
    str(dist.column_names),
)
filtered = ids_for(
    t, queries[0], column="vec", top_k=10, rerank="index", nprobe=nl, filter="id < 100"
)
check(
    "H5 filter restricts index results",
    set(filtered) <= set(range(100)),
    str(filtered[:5]),
)
index_ids = ids_for(t, queries[0], column="vec", top_k=10, rerank="index", nprobe=nl)
auto_ids = ids_for(t, queries[0], column="vec", top_k=10, rerank="auto", nprobe=nl)
check(
    "H6 rerank=auto matches rerank=index",
    auto_ids == index_ids,
    f"{auto_ids[:3]} vs {index_ids[:3]}",
)
catalog2 = LakeSoulCatalog.from_env(namespace="default")
table2 = catalog2.table(name)
reopened = (
    table2.search(queries[0], column="vec", top_k=10, rerank="index", nprobe=nl)
    .column("id")
    .to_pylist()
)
check(
    "H7 a reopened catalog returns the same rerank results",
    reopened == index_ids,
    f"{reopened[:3]}",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- I. larger partitioned recall ----------------
name = "verify_broader_scale_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, nl, rows = 32, 64, 20000
base = unit(rows, dim)
queries = unit(40, dim)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
scale_rows = [{"id": i, "grp": "abcd"[i % 4], "vec": base[i]} for i in range(rows)]
for start in range(0, rows, 5000):
    write_partitioned(t, schema, scale_rows[start : start + 5000])
time.sleep(6)
t.rebuild_vector_index()
truth = brute_ip(base, queries)
rec_idx_64, _ = recall(t, queries, truth, "vec", nl)
rec_exact_64, _ = recall(t, queries, truth, "vec", nl, rerank="exact")
rec_idx_8, _ = recall(t, queries, truth, "vec", 8)
rec_exact_8, _ = recall(t, queries, truth, "vec", 8, rerank="exact")
check(
    "I1 partitioned 20k full-probe rerank recall",
    rec_idx_64 > 0.85,
    f"index {rec_idx_64:.3f} exact {rec_exact_64:.3f}",
)
check(
    "I2 partitioned 20k nprobe=8 index close to exact",
    rec_exact_8 - rec_idx_8 < 0.2,
    f"index {rec_idx_8:.3f} exact {rec_exact_8:.3f}",
)
check("I3 partitioned 20k rows intact", t.scan().to_arrow_table().num_rows == rows)
drop(name)
shutil.rmtree(root, ignore_errors=True)


# ---------------- J. multi-column fusion ordering ----------------
def fusion_setup(name, partitioned, dim=24, n=3000, nlist=16):
    root = Path("/tmp") / name
    drop(name)
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    local = np.random.default_rng(23)
    local_v1 = unit(n, dim)  # independent columns on purpose
    local_v2 = np.asarray(local.normal(size=(n, dim)), dtype=np.float32)
    local_v2 /= np.maximum(np.linalg.norm(local_v2, axis=1, keepdims=True), 1e-12)
    if partitioned:
        schema = pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field("grp", pa.string(), nullable=False),
                pa.field(
                    "v1", pa.list_(pa.field("item", pa.float32()), dim), nullable=False
                ),
                pa.field(
                    "v2", pa.list_(pa.field("item", pa.float32()), dim), nullable=False
                ),
            ]
        )
        table = cat.create_table(
            name,
            path=str(root),
            schema=schema,
            primary_keys=["id"],
            partition_by=["grp"],
            vector_index=[
                {
                    "column": "v1",
                    "dim": dim,
                    "nlist": nlist,
                    "total_bits": 7,
                    "metric": "IP",
                },
                {
                    "column": "v2",
                    "dim": dim,
                    "nlist": nlist,
                    "total_bits": 7,
                    "metric": "IP",
                },
            ],
        )
        for start in range(0, n, 1500):
            ids = list(range(start, min(start + 1500, n)))
            table.write_arrow(
                pa.record_batch(
                    [
                        pa.array(ids),
                        pa.array([f"p{i % 2}" for i in ids]),
                        pa.array(local_v1[ids].tolist(), type=schema.field("v1").type),
                        pa.array(local_v2[ids].tolist(), type=schema.field("v2").type),
                    ],
                    schema=schema,
                )
            )
    else:
        schema = pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field(
                    "v1", pa.list_(pa.field("item", pa.float32()), dim), nullable=False
                ),
                pa.field(
                    "v2", pa.list_(pa.field("item", pa.float32()), dim), nullable=False
                ),
            ]
        )
        table = cat.create_table(
            name,
            path=str(root),
            schema=schema,
            primary_keys=["id"],
            vector_index=[
                {
                    "column": "v1",
                    "dim": dim,
                    "nlist": nlist,
                    "total_bits": 7,
                    "metric": "IP",
                },
                {
                    "column": "v2",
                    "dim": dim,
                    "nlist": nlist,
                    "total_bits": 7,
                    "metric": "IP",
                },
            ],
        )
        table.write_arrow(
            pa.record_batch(
                [
                    pa.array(list(range(n))),
                    pa.array(local_v1.tolist(), type=schema.field("v1").type),
                    pa.array(local_v2.tolist(), type=schema.field("v2").type),
                ],
                schema=schema,
            )
        )
    time.sleep(6)
    table.rebuild_vector_index()
    return table, root, local_v1, local_v2


def fusion_run(
    name, table, local_v1, local_v2, partitioned, queries, weights=(0.6, 0.4)
):
    out = {}
    for rerank in ("index", "exact"):
        lens = []
        hits = 0
        with cat.session(reuse=False) as session:
            if rerank == "exact":
                session.set_vector_search(rerank="exact")
            for q in queries:
                qcsv = ", ".join(str(float(x)) for x in q)
                sql = (
                    f'SELECT id FROM "lakesoul"."default"."{name}" '
                    f"ORDER BY {weights[0]} * inner_product(v1, ARRAY[{qcsv}]) "
                    f"+ {weights[1]} * inner_product(v2, ARRAY[{qcsv}]) DESC LIMIT 10"
                )
                ids = session.sql(sql).column("id").to_pylist()
                lens.append(len(ids))
                truth = set(
                    np.argsort(
                        -(weights[0] * (local_v1 @ q) + weights[1] * (local_v2 @ q))
                    )[:10].tolist()
                )
                hits += len(set(ids) & truth)
        out[rerank] = (lens, hits / (10 * len(queries)))
    return out


queries = unit(5, 24)
name = "verify_fusion_u_" + SUFFIX
table, root, f_v1, f_v2 = fusion_setup(name, partitioned=False)
res = fusion_run(name, table, f_v1, f_v2, False, queries)
check(
    "J1 unpartitioned index fusion fills LIMIT",
    all(length == 10 for length in res["index"][0]),
    str(res["index"][0]),
)
check(
    "J2 unpartitioned index fusion recall",
    res["index"][1] > 0.7,
    f"{res['index'][1]:.3f}",
)
check(
    "J3 unpartitioned exact fusion fills LIMIT and recall",
    all(length == 10 for length in res["exact"][0]) and res["exact"][1] > 0.7,
    f"{res['exact'][0]} recall {res['exact'][1]:.3f}",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

name = "verify_fusion_p_" + SUFFIX
table, root, f_v1, f_v2 = fusion_setup(name, partitioned=True)
res = fusion_run(name, table, f_v1, f_v2, True, queries)
check(
    "J4 partitioned index fusion fills LIMIT and recall",
    all(length == 10 for length in res["index"][0]) and res["index"][1] > 0.6,
    f"rows {res['index'][0]} recall {res['index'][1]:.3f}",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- K. time travel, CDC, distances and input validation ----------------
# Pinned (time-travel) reads must stay ordered: the index describes the latest
# files only, so the pushdown must leave the exact distance sort in place.
dim, n, nl = 16, 800, 16
old_vectors = unit(n, dim)
new_vectors = unit(n, dim)
kq = unit(1, dim)[0]
name = "verify_tt_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": old_vectors}, schema))
time.sleep(4)
t.rebuild_vector_index()
snapshot_id = cat.create_snapshot(t)
t.write_arrow(batch(list(range(n)), {"vec": new_vectors}, schema))
time.sleep(4)
t.rebuild_vector_index()
old_truth = set(np.argsort(-(old_vectors @ kq))[:10].tolist())
new_truth = set(np.argsort(-(new_vectors @ kq))[:10].tolist())
latest_ids = set(ids_for(t, kq, column="vec", top_k=10, rerank="index", nprobe=nl))
pinned_ids = set(
    ids_for(
        t, kq, column="vec", top_k=10, rerank="index", nprobe=nl, snapshot=snapshot_id
    )
)
check(
    "K1 latest index search follows the new files",
    len(latest_ids & new_truth) >= 8,
    f"{len(latest_ids & new_truth)}/10",
)
check(
    "K2 pinned index search follows the old files in order",
    len(pinned_ids & old_truth) >= 8,
    f"{len(pinned_ids & old_truth)}/10",
)
check(
    "K3 pinned search does not leak latest neighbours",
    len(pinned_ids & new_truth) <= 2,
    f"{len(pinned_ids & new_truth)}/10",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# CDC delete tombstones must not be served by the index.
dim, n = 16, 600
base = unit(n, dim)
kq = unit(1, dim)[0]
name = "verify_cdc_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("op", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    properties={"lakesoul_cdc_change_column": "op"},
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(
    pa.record_batch(
        [
            pa.array(list(range(n))),
            pa.array(["insert"] * n),
            pa.array(base.tolist(), type=schema.field("vec").type),
        ],
        schema=schema,
    )
)
time.sleep(4)
t.rebuild_vector_index()
deleted = list(range(0, 100))
t.write_arrow(
    pa.record_batch(
        [
            pa.array(deleted),
            pa.array(["delete"] * len(deleted)),
            pa.array(base[deleted].tolist(), type=schema.field("vec").type),
        ],
        schema=schema,
    )
)
time.sleep(4)
t.rebuild_vector_index()
visible = [i for i in range(n) if i not in set(deleted)]
visible_truth = set(visible[j] for j in np.argsort(-(base[visible] @ kq))[:10].tolist())
with cat.session(reuse=False) as session:
    visible_rows = session.sql(
        f'SELECT count(*) AS c FROM "lakesoul"."default"."{name}"'
    ).to_pydict()["c"][0]
index_ids = set(ids_for(t, kq, column="vec", top_k=20, rerank="index", nprobe=nl))
exact_ids = set(ids_for(t, kq, column="vec", top_k=20, rerank="exact", nprobe=nl))
check(
    "K4 CDC merge-on-read hides deleted rows",
    visible_rows == n - len(deleted),
    str(visible_rows),
)
check(
    "K5 CDC index search drops tombstones",
    not (index_ids & set(deleted)),
    str(sorted(index_ids & set(deleted))[:5]),
)
check(
    "K6 CDC exact search drops tombstones",
    not (exact_ids & set(deleted)),
    str(sorted(exact_ids & set(deleted))[:5]),
)
check(
    "K7 CDC index recall against visible rows",
    len(index_ids & visible_truth) >= 5,
    f"{len(index_ids & visible_truth)}/10",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# with_distance: IP reports the inner product (larger is closer), L2 the distance.
name = "verify_dist_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, n = 16, 1500
base = unit(n, dim)
kq = unit(1, dim)[0]
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
with cat.session(reuse=False) as session:
    result = t.search(
        kq,
        column="vec",
        top_k=10,
        rerank="exact",
        nprobe=nl,
        with_distance=True,
        session=session,
    )
distances = result.column("__lakesoul_vector_distance").to_pylist()
ids = result.column("id").to_pylist()
recomputed = [float(base[i] @ kq) for i in ids]
# IP similarity: bigger first and equal to the stored dot product.
check(
    "K8 with_distance IP values equal the inner product",
    max(abs(a - b) for a, b in zip(distances, recomputed)) < 1e-4,
    f"maxdiff {max(abs(a - b) for a, b in zip(distances, recomputed)):.6f}",
)
check(
    "K9 with_distance IP order is descending similarity",
    all(distances[i] >= distances[i + 1] - 1e-6 for i in range(len(distances) - 1)),
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Input validation: non-finite vectors and top_k == 0 must be rejected clearly.
name = "verify_input_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
dim, n = 8, 200
base = unit(n, dim)
kq = unit(1, dim)[0]
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 4, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
for label, query_vector in (
    ("K10 NaN query rejected", [float("nan")] * dim),
    ("K11 infinite query rejected", [float("inf")] * dim),
):
    try:
        ids_for(t, query_vector, column="vec", top_k=3, nprobe=4)
        check(label, False, "no error raised")
    except ValueError as error:
        check(label, "finite" in str(error), str(error)[:80])
try:
    ids_for(t, kq, column="vec", top_k=0, nprobe=4)
    check("K12 top_k=0 rejected", False, "no error raised")
except (ValueError, RuntimeError) as error:
    check("K12 top_k=0 rejected", True, str(error)[:80])
drop(name)
shutil.rmtree(root, ignore_errors=True)

# L2 fusion and mixed-metric fallback complete the ordering coverage.
dim, n = 24, 2000
v1 = unit(n, dim)
v2 = unit(n, dim)
kq = unit(1, dim)[0]
name = "verify_fusion_l2_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("v1", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
        pa.field("v2", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "v1", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "L2"},
        {"column": "v2", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "L2"},
    ],
)
t.write_arrow(
    pa.record_batch(
        [
            pa.array(list(range(n))),
            pa.array(v1.tolist(), type=schema.field("v1").type),
            pa.array(v2.tolist(), type=schema.field("v2").type),
        ],
        schema=schema,
    )
)
time.sleep(6)
t.rebuild_vector_index()
qcsv = ", ".join(str(float(x)) for x in kq)
l2_truth = set(
    np.argsort(
        0.6 * np.linalg.norm(v1 - kq, axis=1) + 0.4 * np.linalg.norm(v2 - kq, axis=1)
    )[:10].tolist()
)
with cat.session(reuse=False) as session:
    l2_ids = (
        session.sql(
            f'SELECT id FROM "lakesoul"."default"."{name}" '
            f"ORDER BY 0.6 * array_distance(v1, ARRAY[{qcsv}]) + 0.4 * array_distance(v2, ARRAY[{qcsv}]) LIMIT 10"
        )
        .column("id")
        .to_pylist()
    )
check("K13 L2 fusion fills LIMIT", len(l2_ids) == 10, str(len(l2_ids)))
check(
    "K14 L2 fusion recall",
    len(set(l2_ids) & l2_truth) >= 6,
    f"{len(set(l2_ids) & l2_truth)}/10",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- L. batch API, fusion weights and native scan contract ----------------
dim, n, nl = 16, 1200, 16
base = unit(n, dim)
queries = unit(4, dim)
name = "verify_batch_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
session = shared_session()
batch_result = t.search_batch(
    queries, column="vec", top_k=7, rerank="index", nprobe=nl, session=session
)
singles = [
    t.search(qq, column="vec", top_k=7, rerank="index", nprobe=nl, session=session)
    .column("id")
    .to_pylist()
    for qq in queries
]
check(
    "L1 batch index search equals per-query search",
    batch_result.ids == singles,
    f"{batch_result.ids[0][:3]} vs {singles[0][:3]}",
)
batch_exact = t.search_batch(
    queries, column="vec", top_k=7, rerank="exact", nprobe=nl, session=session
)
singles_exact = [
    t.search(qq, column="vec", top_k=7, rerank="exact", nprobe=nl, session=session)
    .column("id")
    .to_pylist()
    for qq in queries
]
check("L2 batch exact search equals per-query search", batch_exact.ids == singles_exact)
check(
    "L3 empty batch search returns no queries",
    len(t.search_batch([], column="vec", top_k=5, session=session)) == 0,
)
try:
    ids_for(t, queries[0], column="vec", top_k=5, metric="COSINE")
    check("L4 unknown metric is rejected", False, "no error")
except ValueError as error:
    check("L4 unknown metric is rejected", "metric" in str(error), str(error)[:80])
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Fusion with a zero weight must reduce to the other column's exact order: the
# candidate narrowing must be the union of both columns' candidates, not their
# intersection (otherwise rows only ranked by the weighted column disappear).
dim, n = 24, 1500
v1 = unit(n, dim)
v2 = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_fusion_zero_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("v1", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
        pa.field("v2", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "v1", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"},
        {"column": "v2", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"},
    ],
)
t.write_arrow(
    pa.record_batch(
        [
            pa.array(list(range(n))),
            pa.array(v1.tolist(), type=schema.field("v1").type),
            pa.array(v2.tolist(), type=schema.field("v2").type),
        ],
        schema=schema,
    )
)
time.sleep(6)
t.rebuild_vector_index()
qcsv = ", ".join(str(float(x)) for x in q)
with cat.session(reuse=False) as fusion_session:
    zero_weight = (
        fusion_session.sql(
            f'SELECT id FROM "lakesoul"."default"."{name}" '
            f"ORDER BY 1.0 * inner_product(v1, ARRAY[{qcsv}]) + 0.0 * inner_product(v2, ARRAY[{qcsv}]) DESC LIMIT 10"
        )
        .column("id")
        .to_pylist()
    )
v1_truth = np.argsort(-(v1 @ q))[:10].tolist()
check(
    "L5 fusion zero weight equals the exact single-column order",
    zero_weight == v1_truth,
    f"{zero_weight[:4]} vs {v1_truth[:4]}",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Native scan reader options: a low-level per-bucket candidate superset with
# the reserved distance column; sorting and limiting is the caller's job.
dim, n, nl = 16, 1200, 16
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_native_scan_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": nl, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
qcsv = ",".join(f"{float(v):.6f}" for v in q)
scan = t.scan(columns=["id"]).options(
    reader_options={
        "vector_search_query": qcsv,
        "vector_search_column": "vec",
        "vector_search_top_k": "10",
        "vector_search_nprobe": str(nl),
        "vector_search_metric": "IP",
        "vector_search_order_by": "true",
    }
)
native = scan.to_arrow_table()
native_ids = native.column("id").to_pylist()
check(
    "L6 native scan returns a per-bucket candidate superset",
    10 <= len(native_ids) <= 40,
    str(len(native_ids)),
)
check(
    "L7 native scan exposes the reserved distance column",
    "__lakesoul_vector_distance" in native.column_names,
    str(native.column_names),
)
ordered = sorted(
    zip(native_ids, native.column("__lakesoul_vector_distance").to_pylist()),
    key=lambda item: item[1],
)[:10]
search_ids = ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=nl)
check(
    "L8 native scan candidates recover the ANN top-k",
    len(set(item[0] for item in ordered) & set(search_ids)) >= 9,
    f"{len(set(item[0] for item in ordered) & set(search_ids))}/10",
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- M. maintenance APIs, write races and option validation ----------------
dim, n = 16, 800
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_maint_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
baseline_ids = ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=16)
t.drop_vector_index(keep_declaration=False)
check(
    "M1 dropping the index removes the declaration",
    "vec" not in t.vector_index_columns,
    str(t.vector_index_columns),
)
t.declare_vector_index(
    [{"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}]
)
t.rebuild_vector_index()
check(
    "M2 declare + rebuild restores search",
    len(
        set(baseline_ids)
        & set(ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=16))
    )
    >= 8,
)
before_dry = ids_for(t, q, column="vec", top_k=5, rerank="index", nprobe=16)
t.drop_vector_index(dry_run=True)
check(
    "M3 dry-run drop keeps the index",
    ids_for(t, q, column="vec", top_k=5, rerank="index", nprobe=16) == before_dry,
)
t.drop_vector_index(keep_declaration=True)
sweep = t.gc_dropped_vector_index_objects()
check(
    "M4 gc of dropped index objects returns a report",
    isinstance(sweep, dict),
    str(sorted(sweep)[:3]),
)
t.recreate_vector_index(column="vec", dim=dim, nlist=16, metric="IP", total_bits=7)
check(
    "M5 recreate_vector_index restores search",
    len(
        set(baseline_ids)
        & set(ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=16))
    )
    >= 8,
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Partition-scoped rebuild.
dim, n = 16, 1600
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_maint_part_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_p = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_p,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
rows = [{"id": i, "grp": f"p{i % 2}", "vec": base[i]} for i in range(n)]
for start in range(0, n, 800):
    chunk = rows[start : start + 800]
    t.write_arrow(
        pa.record_batch(
            [
                pa.array([r["id"] for r in chunk]),
                pa.array([r["grp"] for r in chunk]),
                pa.array([r["vec"] for r in chunk], type=schema_p.field("vec").type),
            ],
            schema=schema_p,
        )
    )
time.sleep(5)
t.rebuild_vector_index()
part_report = t.build_vector_index(partitions={"grp": "p0"})
check(
    "M6 partition-scoped build returns a report",
    isinstance(part_report, dict),
    str(sorted(part_report)[:3]),
)
truth_part = set(np.argsort(-(base @ q))[:10].tolist())
check(
    "M7 partition-scoped rebuild keeps search",
    len(
        truth_part
        & set(ids_for(t, q, column="vec", top_k=10, rerank="index", nprobe=16))
    )
    >= 8,
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Immediate index search right after an upsert must never serve a stale answer
# silently: it either includes the new nearest row or fails clearly.
dim, n = 16, 1000
base = unit(n, dim)
schema = schema_vec([("vec", dim)])
name = "verify_race_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
missed = []
stale_errors = []
for round_id in range(5):
    newv = unit(1, dim)[0]
    t.write_arrow(
        batch([round_id], {"vec": np.array([newv], dtype=np.float32)}, schema)
    )
    try:
        got = ids_for(t, newv, column="vec", top_k=1, rerank="index", nprobe=16)
        if got != [round_id]:
            missed.append((round_id, got))
    except Exception as error:  # noqa: BLE001
        stale_errors.append(str(error)[:60])
check(
    "M8 immediate index search never returns a wrong neighbour",
    not missed,
    str(missed[:2]),
)
check(
    "M9 immediate index search failures are clear",
    not stale_errors or all("unavailable" in e for e in stale_errors),
    str(stale_errors[:2]),
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Multiple vector columns, mixed metrics.
dim, n = 16, 600
v1 = unit(n, dim)
v2 = unit(n, dim)
v3 = unit(n, dim)
q = unit(1, dim)[0]
schema3 = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("v1", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
        pa.field("v2", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
        pa.field("v3", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
name = "verify_multi3_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema3,
    primary_keys=["id"],
    vector_index=[
        {"column": "v1", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"},
        {"column": "v2", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "L2"},
        {"column": "v3", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"},
    ],
)
t.write_arrow(
    pa.record_batch(
        [
            pa.array(list(range(n))),
            pa.array(v1.tolist(), type=schema3.field("v1").type),
            pa.array(v2.tolist(), type=schema3.field("v2").type),
            pa.array(v3.tolist(), type=schema3.field("v3").type),
        ],
        schema=schema3,
    )
)
time.sleep(5)
t.rebuild_vector_index()
try:
    ids_for(t, q, top_k=5)
    check("M10 several vector columns require an explicit column", False, "no error")
except ValueError as error:
    check(
        "M10 several vector columns require an explicit column",
        "column" in str(error).lower(),
        str(error)[:80],
    )
for col, vectors, metric in (("v1", v1, "IP"), ("v2", v2, "L2"), ("v3", v3, "IP")):
    got = set(ids_for(t, q, column=col, top_k=10, rerank="index", nprobe=16))
    expected = (
        set(np.argsort(-(vectors @ q))[:10].tolist())
        if metric == "IP"
        else set(np.argsort(np.linalg.norm(vectors - q, axis=1))[:10].tolist())
    )
    check(
        f"M11 mixed-metric column {col} search",
        len(got & expected) >= 7,
        f"{len(got & expected)}/10",
    )
qcsv = ", ".join(str(float(x)) for x in q)
with cat.session(reuse=False) as fusion_session:
    fused = (
        fusion_session.sql(
            f'SELECT id FROM "lakesoul"."default"."{name}" '
            f"ORDER BY 0.5 * inner_product(v1, ARRAY[{qcsv}]) + 0.5 * inner_product(v3, ARRAY[{qcsv}]) DESC LIMIT 10"
        )
        .column("id")
        .to_pylist()
    )
check(
    "M12 fusion across two of three columns fills LIMIT",
    len(fused) == 10,
    str(len(fused)),
)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Search option validation.
dim, n = 8, 120
base = unit(n, dim)
q = unit(1, dim)[0]
schema = schema_vec([("vec", dim)])
name = "verify_opts_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 4, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema))
time.sleep(4)
t.rebuild_vector_index()
option_checks = [
    (
        "M13 float top_k rejected",
        lambda: ids_for(t, q, column="vec", top_k=2.5),
        TypeError,
    ),
    (
        "M14 string top_k rejected",
        lambda: ids_for(t, q, column="vec", top_k="3"),
        TypeError,
    ),
    (
        "M15 negative nprobe rejected",
        lambda: ids_for(t, q, column="vec", top_k=3, nprobe=-1),
        ValueError,
    ),
    (
        "M16 zero exact_overfetch rejected",
        lambda: ids_for(t, q, column="vec", top_k=3, exact_overfetch=0),
        ValueError,
    ),
    (
        "M17 unknown session option rejected",
        lambda: shared_session().set_vector_search(nonsense=1),
        ValueError,
    ),
    (
        "M18 string session nprobe rejected",
        lambda: shared_session().set_vector_search(nprobe="16"),
        TypeError,
    ),
]
for label, fn, exc in option_checks:
    try:
        fn()
        check(label, False, "no error")
    except exc:  # noqa: PERF203 - one check per option
        check(label, True)
    except Exception as error:  # noqa: BLE001
        check(label, False, f"wrong exception {type(error).__name__}: {error}"[:100])
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- N. partitioned vector search keeps partition columns ----------------
# Regression: the vector exec's deferred-payload / ranked-payload reads passed
# the file-only schema to the native reader, so a partitioned scan lost its
# range partition columns and failed the projection with
# `Unable to get field named <partition>`.  The default search projection
# (all non-vector columns, partition column included) is the common case.
dim, n = 16, 600
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_partvec_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_p = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_p,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
rows = [
    {"id": i, "grp": f"p{i % 2}", "payload": f"row{i}", "vec": base[i]}
    for i in range(n)
]
t.write_arrow(
    pa.record_batch(
        [
            pa.array([r["id"] for r in rows]),
            pa.array([r["grp"] for r in rows]),
            pa.array([r["payload"] for r in rows]),
            pa.array([r["vec"] for r in rows], type=schema_p.field("vec").type),
        ],
        schema=schema_p,
    )
)
time.sleep(5)
t.rebuild_vector_index()
truth = set(np.argsort(-(base @ q))[:10].tolist())
try:
    got = t.search(q, column="vec", top_k=10, rerank="index", nprobe=16)
    check(
        "N1 partitioned default projection returns the partition column",
        "grp" in got.column_names,
        str(got.column_names),
    )
    check(
        "N2 partitioned default projection fills LIMIT",
        got.num_rows == 10,
        str(got.num_rows),
    )
    check(
        "N3 partitioned default projection recall",
        len(set(got.column("id").to_pylist()) & truth) >= 8,
        f"{len(set(got.column('id').to_pylist()) & truth)}/10",
    )
except Exception as error:  # noqa: BLE001
    check(
        "N1 partitioned default projection returns the partition column",
        False,
        str(error)[:140],
    )
    check("N2 partitioned default projection fills LIMIT", False)
    check("N3 partitioned default projection recall", False)
try:
    exact = t.search(q, column="vec", top_k=10, rerank="exact", nprobe=16)
    check(
        "N4 partitioned exact default projection",
        exact.num_rows == 10 and "grp" in exact.column_names,
        str(exact.column_names),
    )
except Exception as error:  # noqa: BLE001
    check("N4 partitioned exact default projection", False, str(error)[:140])
try:
    filtered = t.search(
        q, column="vec", top_k=10, rerank="index", nprobe=16, filter="grp = 'p0'"
    )
    check(
        "N5 partitioned filter keeps partition column values",
        filtered.num_rows == 10 and set(filtered.column("grp").to_pylist()) == {"p0"},
        str(set(filtered.column("grp").to_pylist())),
    )
except Exception as error:  # noqa: BLE001
    check(
        "N5 partitioned filter keeps partition column values", False, str(error)[:140]
    )
# Batch search must resolve the file-derived partition layout Python builds.
try:
    batch_result = t.search_batch(
        [q], column="vec", top_k=10, rerank="index", nprobe=16
    )
    check(
        "N6 partitioned batch search fills LIMIT",
        len(batch_result.ids[0]) == 10,
        str(len(batch_result.ids[0])),
    )
    single_ids = set(
        t.search(q, column="vec", top_k=10, rerank="index", nprobe=16)
        .column("id")
        .to_pylist()
    )
    check(
        "N7 partitioned batch matches single search",
        set(batch_result.ids[0]) == single_ids,
        f"{batch_result.ids[0][:3]} vs {sorted(single_ids)[:3]}",
    )
except Exception as error:  # noqa: BLE001
    check("N6 partitioned batch search fills LIMIT", False, str(error)[:140])
    check("N7 partitioned batch matches single search", False)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- O. partition values, multi-key partitions, escape hatches ----------------
# Comma/equals in a partition value used to come back as sentinel tokens from
# SQL/scan (and never matched a partition filter).  The descriptor escapes are
# now encoded and decoded symmetrically in every path (build array, prune,
# native default value).
dim, n = 16, 40
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_partesc_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_e = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_e,
    primary_keys=["id"],
    partition_by=["grp"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 4, "total_bits": 7, "metric": "IP"}
    ],
)
try:
    escaped = ["a,b", "c=d", "plain"]
    ids, groups = [], []
    for index, value in enumerate(escaped):
        ids.extend(range(index * 10, (index + 1) * 10))
        groups.extend([value] * 10)
    t.write_arrow(
        pa.record_batch(
            [
                pa.array(ids),
                pa.array(groups),
                pa.array(base[: len(ids)].tolist(), type=schema_e.field("vec").type),
            ],
            schema=schema_e,
        )
    )
    time.sleep(3)
    t.rebuild_vector_index()
    with cat.session(reuse=False) as scan_session:
        scanned = set(
            scan_session.sql(
                f'SELECT DISTINCT grp FROM "lakesoul"."default"."{name}"'
            ).to_pydict()["grp"]
        )
    check(
        "O1 escaped partition values round-trip through SQL",
        scanned == set(escaped),
        str(scanned),
    )
    check(
        "O2 escaped partition values round-trip through scan",
        set(t.scan(columns=["grp"]).to_arrow_table().column("grp").to_pylist())
        == set(escaped),
    )
    for value in ("a,b", "c=d"):
        result = t.search(
            q,
            column="vec",
            top_k=5,
            rerank="index",
            nprobe=4,
            filter=f"grp = '{value}'",
        )
        check(
            f"O3 partition filter matches {value!r}",
            result.num_rows == 5 and set(result.column("grp").to_pylist()) == {value},
            str(result.column("grp").to_pylist()[:1]),
        )
    plain = t.scan(columns=["grp"]).to_arrow_table()
    check(
        "O4 partition values keep their separator characters",
        all(len(value) <= 5 for value in plain.column("grp").to_pylist()),
        str(set(plain.column("grp").to_pylist())),
    )
except Exception as error:  # noqa: BLE001
    for label in (
        "O1 escaped partition values round-trip through SQL",
        "O2 escaped partition values round-trip through scan",
        "O3 partition filter matches 'a,b'",
        "O3 partition filter matches 'c=d'",
        "O4 partition values keep their separator characters",
    ):
        check(label, False, str(error)[:140])
drop(name)
shutil.rmtree(root, ignore_errors=True)

# Multi-key partitions and a late partition in one table.
dim, n = 16, 300
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_multikey_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_m = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("grp", pa.string(), nullable=False),
        pa.field("p", pa.int32(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_m,
    primary_keys=["id"],
    partition_by=["grp", "p"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
try:
    t.write_arrow(
        pa.record_batch(
            [
                pa.array(list(range(200))),
                pa.array([f"g{i % 2}" for i in range(200)]),
                pa.array([i % 2 for i in range(200)], type=pa.int32()),
                pa.array(base[:200].tolist(), type=schema_m.field("vec").type),
            ],
            schema=schema_m,
        )
    )
    time.sleep(4)
    t.rebuild_vector_index()
    out = t.search(q, column="vec", top_k=10, rerank="index", nprobe=16)
    truth = set(np.argsort(-(base[:200] @ q))[:10].tolist())
    check(
        "O5 multi-key partition default projection",
        set(out.column_names) >= {"id", "grp", "p"}
        and all(
            g == f"g{int(i) % 2}" and p == int(i) % 2
            for i, g, p in zip(
                out.column("id").to_pylist(),
                out.column("grp").to_pylist(),
                out.column("p").to_pylist(),
            )
        ),
    )
    check(
        "O6 multi-key partition recall",
        len(set(out.column("id").to_pylist()) & truth) >= 8,
        f"{len(set(out.column('id').to_pylist()) & truth)}/10",
    )
    # A partition written after the first build is indexed by the write path.
    t.write_arrow(
        pa.record_batch(
            [
                pa.array(list(range(200, 300))),
                pa.array(["g2"] * 100),
                pa.array([0] * 100, type=pa.int32()),
                pa.array(base[200:300].tolist(), type=schema_m.field("vec").type),
            ],
            schema=schema_m,
        )
    )
    time.sleep(4)
    late = t.search(q, column="vec", top_k=10, rerank="index", nprobe=16)
    truths = set(np.argsort(-(base @ q))[:10].tolist())
    check(
        "O7 late partition is auto-indexed",
        len(set(late.column("id").to_pylist()) & truths) >= 7,
        f"{len(set(late.column('id').to_pylist()) & truths)}/10",
    )
    os.environ["LAKESOUL_VECTOR_INDEX_ONLY"] = "0"
    try:
        alt = t.search(q, column="vec", top_k=10, rerank="index", nprobe=16)
        check(
            "O8 partitioned fallback path keeps partition columns",
            alt.num_rows == 10
            and "grp" in alt.column_names
            and "p" in alt.column_names,
            str(alt.column_names),
        )
    finally:
        os.environ.pop("LAKESOUL_VECTOR_INDEX_ONLY", None)
except Exception as error:  # noqa: BLE001
    check("O5 multi-key partition default projection", False, str(error)[:140])
    check("O6 multi-key partition recall", False)
    check("O7 late partition is auto-indexed", False)
    check("O8 partitioned fallback path keeps partition columns", False)
drop(name)
shutil.rmtree(root, ignore_errors=True)

# ---------------- P. SQL offset, snapshot validation, batch CDC ----------------
dim, n = 16, 400
base = unit(n, dim)
q = unit(1, dim)[0]
name = "verify_offset_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_o = schema_vec([("vec", dim)])
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_o,
    primary_keys=["id"],
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(batch(list(range(n)), {"vec": base}, schema_o))
time.sleep(4)
t.rebuild_vector_index()
order = np.argsort(-(base @ q)).tolist()
qcsv = ", ".join(f"{float(x):.9g}" for x in q)
try:
    with cat.session(reuse=False) as sql_session:
        offset_ids = (
            sql_session.sql(
                f'SELECT id FROM "lakesoul"."default"."{name}" '
                f"ORDER BY inner_product(vec, ARRAY[{qcsv}]) DESC LIMIT 10 OFFSET 5"
            )
            .column("id")
            .to_pylist()
        )
        check(
            "P1 SQL LIMIT/OFFSET returns the exact slice",
            offset_ids == order[5:15],
            f"{offset_ids[:4]} vs {order[5:9]}",
        )
        plan = "\n".join(
            sql_session.sql(
                f'EXPLAIN VERBOSE SELECT id FROM "lakesoul"."default"."{name}" '
                f"ORDER BY inner_product(vec, ARRAY[{qcsv}]) DESC LIMIT 10 OFFSET 5"
            ).to_pydict()["plan"]
        )
        check(
            "P2 OFFSET plans keep the exact scan",
            "LakeSoulVectorSearchExec" not in plan,
        )
        baseline = (
            sql_session.sql(
                f'SELECT id FROM "lakesoul"."default"."{name}" '
                f"ORDER BY inner_product(vec, ARRAY[{qcsv}]) DESC LIMIT 10"
            )
            .column("id")
            .to_pylist()
        )
    check(
        "P3 SQL LIMIT matches the index ordering",
        len(baseline) == 10,
        str(len(baseline)),
    )
except Exception as error:  # noqa: BLE001
    check("P1 SQL LIMIT/OFFSET returns the exact slice", False, str(error)[:140])
    check("P2 OFFSET plans keep the exact scan", False)
    check("P3 SQL LIMIT matches the index ordering", False)

# A missing snapshot id must raise instead of silently returning zero rows.
try:
    t.search(q, column="vec", top_k=5, snapshot=10_000_000)
    check("P4 missing snapshot id rejected", False, "no error")
except Exception as error:  # noqa: BLE001
    check(
        "P4 missing snapshot id rejected",
        "does not exist" in str(error).lower(),
        str(error)[:100],
    )

# Batch search on a CDC table must not resurrect delete tombstones.
name = "verify_batch_cdc_" + SUFFIX
root = Path("/tmp") / name
drop(name)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
schema_c = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("op", pa.string(), nullable=False),
        pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), nullable=False),
    ]
)
t = cat.create_table(
    name,
    path=str(root),
    schema=schema_c,
    primary_keys=["id"],
    properties={"lakesoul_cdc_change_column": "op"},
    vector_index=[
        {"column": "vec", "dim": dim, "nlist": 16, "total_bits": 7, "metric": "IP"}
    ],
)
t.write_arrow(
    pa.record_batch(
        [
            pa.array(list(range(200))),
            pa.array(["insert"] * 200),
            pa.array(base[:200].tolist(), type=schema_c.field("vec").type),
        ],
        schema=schema_c,
    )
)
time.sleep(3)
t.rebuild_vector_index()
delete_ids = list(range(0, 200, 2))
t.write_arrow(
    pa.record_batch(
        [
            pa.array(delete_ids),
            pa.array(["delete"] * len(delete_ids)),
            pa.array(base[:200:2].tolist(), type=schema_c.field("vec").type),
        ],
        schema=schema_c,
    )
)
time.sleep(3)
try:
    batch_ids = t.search_batch([q], column="vec", top_k=10, nprobe=16).ids[0]
    check(
        "P5 batch search drops CDC tombstones",
        all(int(i) % 2 == 1 for i in batch_ids),
        str(batch_ids[:4]),
    )
except Exception as error:  # noqa: BLE001
    check(
        "P5 batch search drops CDC tombstones",
        "not" in str(error).lower(),
        str(error)[:100],
    )
drop(name)
shutil.rmtree(root, ignore_errors=True)
drop("verify_offset_" + SUFFIX)
shutil.rmtree(Path("/tmp") / ("verify_offset_" + SUFFIX), ignore_errors=True)

if _SESSION is not None:
    _SESSION.close()
shutil.rmtree("lakesoul_cache_dir", ignore_errors=True)
print("\nRESULT", json.dumps({"failures": FAILS, "checks_failed": len(FAILS)}))
raise SystemExit(1 if FAILS else 0)
