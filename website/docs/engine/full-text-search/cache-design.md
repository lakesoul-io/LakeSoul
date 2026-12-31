---
sidebar_position: 4.5
sidebar_label: Cache design
---

# Full-text search cache design

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

This page explains the design of the shared full-text search cache in LakeSoul.
It is the rationale behind the cache summary in
[Architecture and cache](architecture.md); see [Configuration](configuration.md)
for operational parameters and [Benchmarks](benchmarks.md) for the full
measurement tables. It is written for developers changing the cache path and for
operators who size or debug it.

> **Phase 1 scope note.** Sections 1–8 describe the original per-shard cache
> architecture. Phase 1 (2026-12-30) adds multi-split builds, a shard **view**
> plus per-split L1 entries, and deterministic P/S/U placement, and changes the
> affected mechanics to per-split: 2Q admission and fill, half-budget
> eligibility, hard-limit accounting, and fill invalidation. Where a paragraph
> below still uses shard-level wording, the per-split rule in
> [§9.3](#93-cache-granularity-and-future-directions) takes precedence.
> **Phase 1.5 (2026-12-31) adds read-time shard composition:** a multi-split
> shard always composes one shard-wide Tantivy `Index`/`Searcher` at read time,
> split entries hold only immutable `SplitBundle`s, and the shard view may
> cache one composed reader for Full placement. The Phase 1.5 note in §9.3, together
> with the per-split rules, describes current behavior; earlier Phase 1
> measurements retained there are marked as pre-composition historical values.
> Composed-reader caching is admission-checked against conservative L1
> accounting (including the loaded mutation chain's estimated heap and a
> double-charged shared payload); otherwise a Full placement keeps cached split
> entries but uses transient composed readers. For a mutation-backed shard, on a
> shard-view L1 miss the mutation chain is loaded first under the same lazy read
> lease, so the planner reserves the loaded mutation table's actual
> `estimated_heap_bytes()`; a warm view L1 hit skips both the planner and the
> mutation-sidecar read. When the reader is retained, concurrent cold composed
> builds share one reader per view snapshot; otherwise each query builds a
> transient reader.

## 1. Goals and invariants

A text query reads immutable `.split` objects from object storage and opens a
prepared Tantivy index per split. The cache removes repeated reads and opens; it
must never change what a query returns.

**Goals**

- Vector-only query behavior does not regress, and cold text queries or scans
  do not evict hot vector entries by fixed priority.
- Hot text queries hit L1; a restarted process or another process on the same
  host reuses L2.
- A cold miss pays one whole-object read; an L2 hit never unpacks a split into a
  local directory.
- Text, vector and the PK locator share the existing index caches and budgets,
  so no new capacity knob is required.

**Invariants**

- **Object storage is the single source of truth.** L1 and L2 cache only
  immutable data derived from `.split` objects; every cache entry or file can be
  dropped and rebuilt from object storage.
- **The cache never decides correctness.** Coverage proofs, mutation chains,
  CDC visibility, snapshots, exact verification and read leases are still
  checked by the query path; cached prepared readers and statistics only compute
  the same candidates and scores faster.
- **Commit admission is ordered.** Only a commit at least as new as the cached
  entry may replace it; an older-commit reader bypasses the cache; an
  invalidation waits for an in-flight load so a loader cannot resurrect an
  entry.
- **L2 files are key-bound.** The full cache key is written into the file
  header. A path-hash collision or a leftover foreign file is a miss and is
  never deleted; only structural corruption or a failed open check invalidates
  it.
- **L1 keeps a hard per-entry bound.** An entry whose `memory_bytes()` exceeds
  the L1 budget serves the current query but is never inserted, so it cannot
  evict resident entries or stretch the nominal budget. A shard that fits
  neither L1 nor the L2 half-budget takes the same direct loader as cache-off.
- **No query-result cache, no cross-process L1, no distributed cache.**
- **One implementation.** Text, vector and the PK locator share one L1 pool and
  one L2 component; there is no text-specific cache directory, process, or
  eviction framework.

**Why one shared pool instead of per-kind quotas**

Linux page caches, Moka/Caffeine-style caches and single-pool key-value caches
all run one capacity with frequency-aware admission rather than fixed
per-tenant slices. Static slices waste capacity when one class is idle and add
configuration. LakeSoul therefore adds no text-specific capacity variable. QPS
protection comes from four mechanisms instead: real heap accounting in L1,
frequency admission (Moka TinyLFU in L1, 2Q in L2), bounded asynchronous text
resource use, and the explicit rule that when the vector and text hot sets
together exceed the shared budget, the operator scales an existing variable or
separates the workloads into different processes or deployments. Process
boundaries give hard isolation; a cache quota does not.

## 2. Layered architecture

```text
L3  Object storage — single source of truth
      {table}/_text_index/{column}/{partition}/{bucket}/{split_id}.split
        │  L2 miss: one whole-object GET; validate size, header/footer,
        │  num_docs and per-file CRC32 before the bundle enters L1 or 2Q
        ▼
L2  Local disk — one shared IndexDiskCache (one root, budget and LRU)
      <LAKESOUL_CACHE_PATH>/index-cache/
        ├─ segments/   vector segments
        ├─ pk/         primary-key locator indexes
        └─ text/       text split cache files (a namespace name, not a quota)
      One split = one keyed file:
        LSXC header (magic, version, key_len, payload_len, key) + LSTX payload
      Shared LAKESOUL_INDEX_SSD_BYTES budget; global byte LRU; L1-level 2Q
      Temp file + fsync + atomic rename; cross-process lock <hash>.lock.tmp
        │  L2 hit: validate header, key, payload length, file length and
        │  num_docs; ≤1 MiB payload heap-read with CRC; >1 MiB mmap; no unpack
        ▼
L1  Process memory — one shared Moka resident cache (TinyLFU + LRU)
      ├─ text and vector shard entries share one adaptive byte budget
      ├─ text entries charged by private heap: prepared-reader estimate,
      │  heap-backed payload, mutation chain, 128 KiB statistics reservation
      ├─ resolved commit views are resolved per query and shared within the
      │  query; the RetrievalSnapshot boundary for mixed queries is reserved
      │  but not wired into the plan
      └─ leases: SQL, ES gateway and Python/Daft pass an IndexLeaseProvider;
         a loader takes a read lease for the exact resolved commit only on an
         L1 miss
```

- **L3 — object storage.** Holds the only authoritative copy of each `.split`.
  A split costs one whole-object GET on a cold miss and is never read on an L2
  hit.
- **L2 — shared `IndexDiskCache`.** `segments`, `pk` and `text` share one root,
  one `LAKESOUL_INDEX_SSD_BYTES` byte budget and one LRU. `text` is a namespace
  name for classification and directory layout, not a capacity quota.
- **L1 — shared Moka cache.** Text shard entries and vector shard entries
  compete in the same adaptive byte pool under Moka's TinyLFU admission and LRU
  eviction. A text shard entry is a view plus per-split entries: a single-split
  entry holds its prepared reader, a multi-split entry holds only its immutable
  `SplitBundle`, and the view holds the mutation chain, birth versions,
  statistics caches, pending L2 fills and — for Full placement when admitted —
  one composed reader (§9.3).
- **Not cached here.** Query results and leases are not stored in the shared
  cache. Resolved commit views are reused within a query (the catalog keeps its
  own view cache keyed by commit); `RetrievalSnapshot` for mixed queries is a
  reserved boundary (§10).
- **Page cache bypass.** `_text_index` objects bypass the data-page
  `ReadThroughCache`, so splits are not duplicated in the page-cache tier on top
  of the shared index cache.

**Cache access paths**

- **L1 hit.** The query resolves its commit, the cache returns the entry for
  that exact commit, and no lease is acquired and no object-store or disk read
  happens. For a mutation-backed shard, a warm view L1 hit also skips placement
  planning and the mutation-sidecar read.
- **L1 miss, L2 hit.** The loader acquires a read lease for the exact resolved
  commit, validates the keyed cache file, opens the read-only `SplitBundle`
  (mapped or heap-read payload) and inserts the entry into L1. No L3 split
  read. On a view L1 miss, a mutation-backed shard loads its mutation chain
  first under the same lease so the planner can reserve the loaded table's
  actual `estimated_heap_bytes()`.
- **L1 miss, L2 miss.** The loader acquires a read lease, downloads each missing
  split once from L3, validates it and serves the query from an in-memory
  bundle. The split becomes a pending 2Q fill; the second logical search access
  writes L2 asynchronously (strict 2Q).
- **Older commit.** A query that resolved an older commit than the cached entry
  bypasses the cache and runs its own loader without writing, evicting or
  replacing the newer entry.
- **Uncacheable shard.** If no split fits the L2 half-budget and the shard's
  minimum heap footprint (`sum(split.file_size)`) already exceeds L1, the text
  loader skips the shared-cache lookup/insertion and 2Q admission and runs the
  same direct loader as cache-off; each split also skips the L2 lookup at the
  split level (no file open/validation and no L2 miss count). Lease handling is
  unchanged (§4.2, §5.2).

## 3. Store scope and cache keys

The store-scope abstraction is `StoreCacheNamespace`
(`lakesoul-io/src/cache/store_namespace.rs`). It exposes two identities:

- **`token()`** — process-local and used for L1 keys only. It combines a process
  nonce with a store id, so entries never cross a process boundary and cannot
  collide after pointer reuse. A scoped cached entry holds an `Arc` to its
  namespace (and therefore to the store), keeping the allocation alive while
  the entry exists.
- **`disk_identity()`** — the cross-process identity used for L2 keys. For a
  known backend it is `v1|<backend identity>`; for an opaque store it is
  `v1|mem:<token>`, which includes the process nonce and is therefore not
  reused across processes.

Known backend identities are derived from effective backend configuration
(resolved endpoint, bucket, root) and never contain credentials:

- an identity registered at store registration (`LakeSoulS3Store`, HDFS, and
  read-through wrappers around S3);
- a `LakeSoulS3Store<<identity>>` backend identity read from the store's
  display form;
- a canonical `LocalFileSystem` root, after stripping LakeSoul wrapper layers
  such as `MonitoredObjectStore` and `SchemaInferenceStore`.

The cache key no longer hashes a raw `Display`/`Debug` string of the store.
Opaque or unrecognized stores keep allocation identity: two opaque stores are
isolated from each other at the cost of no cross-process reuse.

**Keys**

- L1 text shard: `(Text, token(), normalized index prefix)`, where a trailing
  `/` is trimmed; the entry also records the `commit_id` it was resolved at.
- L1 vector shard: `(Vector, token(), normalized index prefix)`.
- L2 text split: `disk_identity + '\0' + full object path`, where the object
  path is `prefix_without_slash + '/' + split_filename`, for example
  `_text_index/.../<split_id>.split`. The split id is a UUID and a new commit
  creates new splits, so neither commit ids nor mutable metadata appear in the
  key.

**Path hashing and the keyed container**

`IndexDiskCache::path_for("text", key, "split")` hashes the full key with 64-bit
FNV-1a and produces `text/<hash>.split` under the shared cache root. The hash
only locates a file; the full key is stored in the file header:

```text
LSXC container (20-byte fixed header + key + payload)
  magic "LSXC" (4) | version (4) | key_len (4) | payload_len (8) | key | LSTX payload
```

On open, the header's magic, version, key length, payload length and total file
length are validated. Because the header binds the complete key, a hash
collision or a leftover file from another key cannot be opened as this split.
The failure classes are distinct:

- `CacheKeyMismatch` — the file is structurally valid but belongs to another
  key. It is a miss, and the file is left in place.
- I/O `NotFound` — no file; it is a miss.
- Invalid header, wrong version, length mismatch, a truncated payload, or a
  footer/region/`meta.json` validation failure — structural corruption at this
  key; the file is invalidated and refetched from L3.
- Other I/O failures — the query falls back to L3 without deleting the file.

`num_docs` is also compared with the catalog entry in the production L2 open
path, and the header's `payload_len` must equal the catalog's `split.file_size`,
so a stale file with a valid header for the same key but different content is
rejected.

**Key and invalidation matrix**

| Cache object | Key | Reuse condition | Invalidation and eviction |
|---|---|---|---|
| L1 text shard | `(Text, token(), normalized prefix)` + entry `commit_id` | Same commit and entry `memory_bytes()` ≤ L1 budget (an over-budget entry serves the current query without being inserted); same-commit misses load once and waiters reuse the entry; different commits never join | Only a newer commit replaces it; older-commit readers bypass; `invalidate`/`invalidate_scoped_commit` wait for in-flight loads; TinyLFU admission and LRU eviction; prefix invalidation on index drop; single entry above the L1 budget is not inserted |
| L1 vector shard | `(Vector, token(), normalized prefix)` | Existing vector semantics; single entry above the L1 budget is not inserted | Shared Moka budget; competes with text by frequency |
| L1 BM25 statistics | Sorted, deduplicated query terms (or one term) inside the shard snapshot | Same shard snapshot and commit | Bounded Moka caches (64 / 64 / 256 / 1 entries); more than 32 terms not cached; errors not cached; travels with the L1 entry |
| L2 text split | `disk_identity + '\0' + prefix/filename`; file `text/<FNV-1a>.split` | Cache enabled and file length ≤ half the shared L2 budget; keyed header, lengths and `num_docs` valid; CRC rules in §6 | Shared byte LRU; corruption or open failure invalidates and falls back to L3; an over-limit file is not looked up or served and is left in place; key mismatch, I/O `NotFound` and other I/O errors do not delete; cross-process fill lock |
| L2 vector segment / PK locator | Existing keys | Existing vector/PK semantics | Shared byte LRU; no per-kind quota |

A shard that is neither L1-admissible (`sum(split.file_size)` above the L1 budget)
nor L2-eligible (no split file within half the L2 budget) does not use this
matrix: the text loader calls the same direct loader as cache-off (§5.2).

## 4. L1: shared in-process shard cache

L1 is the process-wide Moka cache in `lakesoul-io/src/index/cache.rs`. Entries
are type-erased so text and vector share one byte budget, one TinyLFU admission
and one LRU. A text shard value is a view (split descriptors, placement,
mutation chain, birth versions, statistics caches and pending L2 fills) plus
per-split entries: a single-split entry holds its prepared text index, while a
multi-split entry holds only its immutable `SplitBundle` and the view may cache
one composed shard-wide reader for Full placement when the conservative L1
admission check fits (§9.3).

### 4.1 Commit admission and concurrency

- Shard loads no longer use Moka `try_get_with`. Loaders for one key are
  serialized by one of 64 sharded async locks, and a global invalidation
  `RwLock` orders loads against invalidation; a loader takes the invalidation
  read guard first, then the per-key load lock.
- Same key and same commit: one loader runs, and concurrent waiters re-check
  under the lock and reuse the inserted entry (recorded as a hit).
- Newer commit: after loading, it inserts and replaces the cached entry.
- Older commit: after re-checking under the lock, it bypasses the cache and runs
  its own loader; its result is returned without inserting, evicting or
  replacing the newer entry.
- Different commits never join each other's loader; a loader error belongs to
  that query only and is not propagated to another commit's waiters.
- `invalidate` and `invalidate_scoped_commit` take the write guard, so they wait
  for in-flight loaders and insertions before removing entries; a load started
  before an invalidation cannot resurrect its entry. The scoped variant removes
  an entry only when the stored commit still equals the target, so an old
  commit's L2 fill cannot evict a newer entry; it normalizes the trailing `/` in
  the prefix.
- Keys and invalidation normalize the trailing `/` consistently, so callers
  with or without it address the same shard.

### 4.2 Heap accounting

- L1 charges only process-private heap; it does not charge a split's file size.
  File size belongs to the L2 byte budget and the OS page cache.
- `CachedTextShard::heap_bytes` is private (there is no public `bytes` field)
  and sums:
  - a prepared-reader estimate per split: `size_of::<PreparedTextIndex>()` +
    4 KiB base + 1 KiB per segment;
  - heap-backed payload bytes from `SplitBundle::heap_payload_bytes()`: an L3
    in-memory bundle, a small (≤1 MiB) L2 heap-read, and a large L2 payload
    that fell back to heap reading report their actual payload bytes; a
    successfully mapped L2 payload reports 0;
  - the loaded mutation chain's `estimated_heap_bytes()`;
  - a fixed 128 KiB reservation per shard for the bounded statistics caches.
- For a multi-split Full placement, composed-reader caching is admission-checked.
  For a mutation-backed shard, on a shard-view L1 miss, `open_cached_shard_with`
  loads the mutation chain first, using the same lazy read lease, passes the
  actual loaded mutation table's `estimated_heap_bytes()` into the planner, and
  passes the preloaded mutation state to the view loader (a mutation table can
  be much larger than its record count). The planner reserves that same
  estimated heap—the view weight still charges `estimated_heap_bytes()`—and
  requires room for the view base, that mutation
  heap, the composed-reader estimate, all split-entry fixed estimates, and the
  charged payloads of L1 splits and small (≤1 MiB) L2 splits counted twice
  (view + split entry). A warm view L1 hit skips both the planner and the
  mutation-sidecar read; with warm split entries it acquires no lease. If the
  conservative total does not fit L1, the placement
  stays Full with cached split entries but each query builds a transient
  composed reader. The double charge is intentional conservatism, so memory is
  not under-counted, but tight L1 budgets may disable composed-reader caching.
- mmap file pages are reclaimable OS page cache. Charging them again as split
  size would make a text entry look large while its pages are reclaimable, and
  would evict vector entries for no reason.
- After a successful 2Q fill of a split, only that split's heap-backed L1 entry
  is dropped; the next query reopens it from L2. Large mapped payloads then
  cost only the prepared-reader estimate, while heap-read payloads (≤1 MiB or
  mapping fallback) still charge their bytes.
- These are estimates, not exact heap counters. L1 does enforce a hard
  single-entry limit: `get_or_load` / `get_or_load_scoped` check `memory_bytes()`
  against the L1 budget before inserting. An entry larger than the whole budget
  is still returned to and used by the current query, but it is never inserted;
  each access is a miss that reloads, and a warning logs that the shard exceeds
  the cache budget and reloads on every query. The rule applies to both text and
  vector entries in the shared L1. It keeps one huge shard from evicting resident
  shards and from turning the configured byte budget into a soft bound;
  mapping/address-space risk remains separately bounded by the 4096-mapping cap
  and unlink-only eviction (§5.3). The policy mirrors the vector side: a segment
  above 1/4 of the L2 budget is not cached, and a cluster above its L1
  cluster-cache budget is served without inserting. A text shard that is too
  large in heap form can still enter L1 after an L2 fill, when it reopens
  mmap-backed and reports much smaller private heap.
- If L1 cannot hold the shard's minimum heap footprint and no split is
  L2-eligible, the text loader takes the same direct loader as cache-off instead
  of the shared-cache path (§5.2). Size L1 to cover hot shards, or split shards.

### 4.3 Statistics cache

- Statistics belong to the shard snapshot; there is no global statistics cache.
- Four bounded Moka caches live inside `CachedTextShard`: inclusive
  `CorpusStats` (64 entries), live `CorpusStats` (64), `live_df` (256 terms) and
  `live_base` (1 entry). Keys are query terms sorted and deduplicated (or one
  term), so queries sharing terms reuse work; Moka `try_get_with` gives
  per-key single-flight.
- Queries with more than 32 terms bypass the statistics caches: the caches are
  bounded by entry count, plus per-term (1 KiB) and total query-term (8 KiB)
  byte caps. `live_stats_for_terms_excluding` is query-specific and is not
  cached.
- On mutation-backed or exclusion-filtered shards, explicit
  term/phrase/boolean/boost nodes request live/exclusion-aware statistics (or
  use caller-supplied statistics); only Tantivy 0.26's `PhrasePrefixQuery`
  reads the searcher corpus directly.
- Loader errors stay `Arc<TextError>` instead of being stringified into
  `Invalid` errors; failures are not cached, so a failed query retries.
- Statistics scans, searches and `contains_any_ids` run on the bounded blocking
  pool (§8). The ES gateway computes a shard's live statistics once and supplies
  them to the search collector, avoiding a second scan of the same postings; a
  single mutation-free split without externally supplied statistics keeps the
  local-statistics fast path.
- Statistics caches are created when the shard is loaded and live as long as the
  L1 entry; a new commit starts with empty statistics caches. The fixed 128 KiB
  reservation covers their approximate heap.

## 5. L2 and 2Q admission

### 5.1 Cache file and fill protocol

- One `.split` object is one cache file under
  `<LAKESOUL_CACHE_PATH>/index-cache/text/`, sharing the
  `LAKESOUL_INDEX_SSD_BYTES` budget and the global byte LRU with vector
  `segments` and the PK locator `pk`.
- A split is eligible for L2 only when the cache is enabled and its cache file
  length (`20 + key.len() + split.file_size`) is at most **half** the shared L2
  budget (`LAKESOUL_INDEX_SSD_BYTES / 2`). An ineligible split skips the L2
  lookup at the split level: the loader does not open or validate a cache file
  for it and does not count an L2 miss. It is not queued as pending and the
  planner does not place it in L2. The 1/2 share mirrors the vector rule (a
  vector segment above 1/4 of the budget is not cached): the rule is applied
  per split, keeping one large hot split cacheable while leaving room for other
  splits or vector entries. Split rotation is controlled separately by
  `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (not a cache-capacity setting); to cache a
  given split in L2, size `LAKESOUL_INDEX_SSD_BYTES` to at least twice its cache
  file length.
- An existing cache file above the current per-split half-budget limit is not
  served and is not invalidated by the lookup path: the lookup is skipped and the
  old file is left in place (subject only to normal LRU/startup cleanup). If the
  budget later grows and the file is still valid for its key, a later lookup can
  reuse it; corruption found when an eligible file is actually opened still
  invalidates it as described in §6.
- Fill writes a unique `<uuid>.tmp` in the `text` namespace, fsyncs it
  (`sync_all`), then atomically renames it to `<hash>.split`; the query does not
  wait for the write. The fill task runs on the process-wide runtime, so a
  caller such as the Python native scan dropping its per-call runtime cannot
  cancel it.
- L2 writes are bounded and deduplicated: two concurrent fills per process
  (`TEXT_FILL`), one in-flight fill per split path, and pending bundles are kept
  for retry when a fill fails. `busy`, `retry` and `dedup` keep the pending
  bundle; `fatal` and `rejected` drop it.
- Cross-process coordination uses a sibling `<hash>.lock.tmp` file created with
  `create_new` (O_CREAT|O_EXCL) and removed by an RAII guard. If the file exists
  and its mtime is at least 10 minutes old, it is treated as abandoned and taken
  over (remove and recreate once); if it is still held, the fill returns busy.
  Under the lock:
  - an existing valid file for this key is fully `verify_checksums`-checked,
    reused without rewriting, and its fingerprint is recorded;
  - an existing valid file for another key is preserved and the fill returns
    busy;
  - a missing, corrupt or truncated file at this key is replaced through the
    temp-file and atomic-rename path.
- The lock serializes L2 writes only. A cold miss can still be downloaded once
  by each process; stale-lock takeover has a TOCTOU window and can briefly
  double-write the same split, but temp names are unique and rename is atomic,
  so the cache file is never corrupted. Startup cleanup removes `.tmp` files
  (including `.lock.tmp`) older than one hour; younger abandoned locks are
  covered by the 10-minute stale rule.

**Fill outcomes**

| Outcome | Meaning | Pending bundle |
|---|---|---|
| `written` | A new cache file was written and admitted to the L2 LRU | Consumed |
| `existing` | A valid file for this key already existed, was fully CRC-verified and reused; admitted to the L2 LRU | Consumed |
| `retry` | Transient I/O, write or semaphore failure | Kept for a later search access |
| `busy` | Another process holds the lock, or the path belongs to another key | Kept for a later search access |
| `dedup` | The same split is already being filled in this process | Kept for a later search access |
| `fatal` | The fill task failed to join | Dropped |
| `rejected` | `IndexDiskCache` did not admit the file (for example, the shared budget shrank or the cache was disabled between admission and insert) | Dropped |

Only a `written` fill that is admitted to the L2 LRU increments
`lakesoul_text_cache_fill_bytes_total`; `existing` reuses bytes already on disk.

### 5.2 L1-level 2Q

- Only a logical search access counts: `search_resolved_shard*`,
  `search_request` and the gateway search path
  (`search_resolved_shard_filtered`). Metadata or statistics probes
  (`shard_has_mutation`, `shard_live_stats`, `shard_contains_any_ids`,
  `open_cached_shard`) do not count, so a cold probe cannot trigger a write.
- The counter lives in a bounded process-local table (4096 entries) keyed by
  `(namespace token, prefix, commit_id)`, not in the L1 entry. Clearing the
  table only forgets 2Q history; cached data remains valid. Process-local
  admission and in-flight mutexes recover from poisoning. Because the counter is
  not stored in the L1 entry, an L2-eligible shard that is too large for L1 still
  accumulates logical accesses and can fill L2 on the second one even though it
  is never inserted into L1.
- On the first logical search access, an L2-placed split missing from L2 is
  downloaded from L3, opened as an in-memory bundle and kept as a pending bundle
  in its split entry; it does not write L2. This is strict 2Q: even when the
  entry's `heap_bytes` exceeds the L1 budget, the first access does not trigger
  a fill.
- The asynchronous fill starts only when that split is searched a second time.
  If L2 already has a valid file, the access is a hit and there is nothing to
  fill.
- After a split is filled, only that split's heap-backed L1 entry is dropped;
  the next access reopens it from L2. Large mapped payloads then take little
  L1, while heap-read payloads stay charged.
- One-shot shards never reach the second access, so short-lived workers do not
  write L2, and this applies regardless of the shard's L1 footprint. See §10 for
  the worker-lifetime and build-side limits.

**Uncacheable shards bypass the cache path.** Before opening a text shard, the
loader evaluates two admissibility checks: `l2_eligible` is true when the cache is
enabled and at least one split's cache file (`20 + key.len() + split.file_size`)
fits within half the shared L2 budget; `min_heap_bytes` is `sum(split.file_size)`
over all splits, and `l1_can_hold` is true when an L1 budget exists and is at
least `min_heap_bytes`. If neither holds (`l1_can_hold == false` and
`l2_eligible == false`), neither tier can retain the shard: the loader skips the
L1 get/insert and 2Q admission path and calls the same direct loader used by
cache-off (`load_uncached`). Each ineligible split also skips its L2 lookup at
the split level (no file open/validation and no L2 miss count). Lease handling is
unchanged — the loader still acquires the lease from the configured provider
when it must touch object storage, just like cache-off. Such a shard produces no
L1 entry, no L2 lookup and no L2 fill, so cache-on behaves at cache-off speed
instead of paying cache bookkeeping for a shard that can never hit. If either check passes, the cache path is used; the
single-entry L1 hard limit (§4.2) still serves an entry that turns out larger
than expected without inserting it. Caching can accelerate a shard only through
those two routes: L1 holds its heap form, or L2 holds at least one split and a
fill reopens an entry small enough for L1.

This is the physical boundary of the caching benefit and matches the vector
side: a vector segment above 1/4 of the L2 budget is not cached, and a cluster
above its L1 cluster-cache budget is not inserted. A text shard whose heap form
exceeds L1 can therefore still benefit when L2 holds at least one split and the
fill reopens it as a small mmap-backed entry; for example, a ~688 MB MS MARCO
single split at L1=500MiB and L2=2GiB reopens at ~133 KiB heap, while with L2=0
or 256MiB (half = 128MiB) and L1=500MiB that split fits neither tier and
degrades to cache-off speed.

### 5.3 Mapping policy

- Payload handling depends on size: at most 1 MiB is heap-read and CRC-verified
  on every hit; larger payloads are memory-mapped and follow the CRC rules in
  §6. Mapping is capped at 4096 live mappings per process; when the cap is
  reached or `mmap` fails, the payload is heap-read and CRC-verified instead.
  This avoids exhausting `vm.max_map_count` with many cached splits. Mappings
  are bounded per process and eviction only unlinks cache files, so L2 mappings
  and eviction do not exhaust the process address space. The process gauge
  `lakesoul_text_split_live_mappings` reports the split-bundle mmap count
  sampled at the last cached text shard open (the 4096 cap is unchanged);
  old-commit/L2-mapping retention is
  bounded by the L1 LRU and this cap and has no TTL cleanup. The L1 single-entry
  hard limit (§4.2) likewise keeps one huge shard from evicting resident entries
  or making the nominal L1 budget meaningless.
- Heap-read payload bytes count in L1 accounting; mapped pages belong to the OS
  page cache and are not charged. `SplitBundle::heap_payload_bytes()` reports
  which backing is in use.

### 5.4 Restart cleanup and lazy adoption

- `IndexDiskCache::global()` does not scan the cache directory synchronously on
  the first query; it starts a one-shot background cleanup thread.
- Cleanup deletes only `.tmp` files (including leftover `.lock.tmp` fill locks)
  and zero-length files older than one hour; younger `.tmp` files may be
  in-flight writes. If the total size exceeds the capacity, it evicts untracked
  files by mtime, skipping tracked entries and re-checking the live LRU
  immediately before each unlink.
- Cleanup then adopts the remaining visible untracked files into the LRU in
  mtime order. When `used + size > capacity`, the oldest tracked entries are
  evicted and unlinked outside the state lock. `used_bytes()` therefore reflects
  this process's tracked disk footprint, and later fills evict old files under
  the shared budget instead of letting the directory grow toward 2× capacity. A
  query also adopts a valid file lazily on its first L2 hit.
- Directory creation, LRU eviction unlinks and invalidation unlinks happen
  outside the cache state lock and re-check live entries before unlinking, so a
  file re-inserted concurrently is not deleted.
- Eviction only unlinks; open descriptors, mappings and `Arc`s remain valid on
  Unix, so a query that already opened a split is not invalidated underneath
  itself.
- L2 is one global byte LRU across `segments`, `pk` and `text`; there is no
  namespace priority or fixed quota. The current L2 eviction policy is LRU, not
  an upgraded scan-resistant algorithm (see §10).

### 5.5 PK locator sharing and sparse predicate fallback

- Setting `LAKESOUL_INDEX_SSD_BYTES > 0` also enables the primary-key locator.
  Its mmap indexes live in the same `<LAKESOUL_CACHE_PATH>/index-cache/pk`
  namespace and share the `LAKESOUL_INDEX_SSD_BYTES` budget and global LRU with
  vector segments and text splits. The PK locator is therefore part of the same
  shared L2 pool even though it is not a text-index cache.
- The ES gateway's candidate row fetch is a DataFusion predicate
  `pk IN (candidate ids)` (commonly ~1,000 candidates). When the index cache is
  enabled, that predicate can use the PK locator's random row-id take. On
  medium/large tables the take touches many row chunks and can be slower than a
  sequential scan (for example, ~180 ms versus ~95 ms on a ~171k-row table, and
  ~0.9 s versus ~0.7 s at 8.84M rows across 14 data files with ~67 keys per
  file); this made ES slower with L2 enabled than with the cache off whenever a
  cacheable split existed.
- In `pk_locator.rs`, the predicate path (`try_build_key_inputs`, which includes
  ES candidate fetches) keeps point lookups on the indexed path when
  `key_count < 16`. When `key_count >= 16`, it uses the indexed take only if
  `query_rows >= key_count * 100_000`; otherwise it falls back to the regular
  scan. The secondary-index candidate path (`try_build_key_inputs_encoded`) keeps
  a lower threshold of `4,096 rows/key`. Lazy work units use `unit_count` to
  recover the query-wide row estimate, so the decision does not depend on how the
  scan was partitioned.
- This is a generic rows/keys sparsity rule, not ES-specific logic. The decision
  uses row and key counts only and is independent of the data-file format:
  Vortex and Parquet follow the same rule, and the cache itself does not depend
  on either format. The ES candidate fetch remains executed by DataFusion; the
  fallback ensures enabling the cache does not make it slower.

## 6. Integrity and recovery

### 6.1 Verification by path

Every open validates the LSTX header, footer and region layout (regions ordered
and non-overlapping, valid file names, `meta.json` present); the table lists
the key, size and CRC checks on top of that.

| Path | Payload handling | Checks and CRC scope |
|---|---|---|
| L3 download (L2 miss or invalid cache file) | Heap bundle used by the query | Size equals `split.file_size`; `num_docs` equals the catalog; CRC32 of every file before opening |
| L2 hit, payload ≤1 MiB | Heap read | LSXC header, key, payload length and file length; `num_docs`; CRC32 of every file on every hit |
| L2 hit, payload >1 MiB, mapped (production L2 path) | mmap | LSXC header, key, lengths and `num_docs`; all file CRCs once per process on the first open of an unchanged cache file, keyed by `(path, len, mtime)` (bounded to 4096); later loads of the same unchanged file skip the scan; a rewritten file (new fingerprint) is verified again |
| L2 hit, payload >1 MiB, mapping cap reached or `mmap` failed | Heap read | CRC32 of every file on every hit |
| L2 fill reuses an existing valid file | Bundle reused for the fill | Full `verify_checksums` before reuse; on success its fingerprint is recorded |
| Low-level `SplitBundle`/`BundleDirectory` open of a mapped file | Caller-driven | Each mapped file's CRC32 on its first access through the directory (per opened bundle), unless already verified or marked; unvisited files are not checked until accessed |

- A verification failure in the production L2 open path is an open-stage
  failure: the cache file is invalidated and the split is refetched from L3, so
  a bad file does not stay in L1.
- Failure classification: cache-key mismatch and I/O `NotFound` are misses
  without deletion; corrupt header/size/structure, open-stage CRC failures and
  Tantivy open failures invalidate the file; other I/O failures fall back to L3
  without deleting it. A file is adopted into the LRU only after it is validated
  and opened, so a corrupt or foreign file cannot evict live entries.
- A first L3 download must yield a usable prepared bundle before anything is
  cached; a size mismatch or CRC failure fails the query rather than caching bad
  bytes.

### 6.2 Trust boundary for mapped files

- A large mapped payload skips the full scan on reload once it has been
  verified in this process, keyed by `(path, length, mtime)`. If an external
  process modifies the cache file after verification while preserving its length
  and mtime, later loads in that process do not detect the change. This is a
  deliberate tradeoff to avoid rescanning a large split on every reload; it is
  not equivalent to verifying every payload on every hit.
- The low-level `SplitBundle`/`BundleDirectory` API leaves unvisited files
  unchecked until first access; if corruption is discovered during a query's
  access, that query returns an error instead of retrying automatically. The
  production L2 path catches corruption at open and falls back to L3.
- Small payloads, first L3 downloads and fill reuse of existing files always
  verify every file CRC. The cache file is immutable in normal operation;
  anyone who can rewrite files under `LAKESOUL_CACHE_PATH` is inside the
  integrity trust boundary.

## 7. Leases and GC

### 7.1 Lazy lease acquisition

- `IndexLeaseProvider` (`rust/lakesoul-io/src/index/lease.rs`) is the boundary
  between the cache loader and metadata. The metadata-aware layers implement it
  and pass it to the IO layer: the SQL executor, the ES gateway and the
  Python/Daft text paths (`CatalogTextLeaseProvider`). The executor also passes
  it to global/hybrid statistics, membership helpers and filtered search; the
  gateway passes it to search and statistics; Python calls
  `shard_live_stats_leased` for global statistics.
- The loader calls the provider only on an L1 miss, before it reads object
  storage, with the exact resolved commit (`index_prefix`, `commit_id`,
  generation and version, which the text providers map to
  `acquire_lease_at(index_prefix, commit_id, ttl, owner)`). The lease is held for
  the duration of the load and released when the loader returns. An L1 hit never
  calls the provider and never touches object storage.
- An L1 miss takes the lease even if the split payloads then hit L2: the loader
  has not checked L2 yet and may read the mutation sidecar or fall back to L3.
  For a mutation-backed shard, on a view L1 miss, the mutation chain is loaded
  first under this same lease, and its actual `estimated_heap_bytes()` is passed
  to the L1 planner; a warm view L1 hit skips both the planner and the
  mutation-sidecar read and acquires no lease when the split entries also hit
  L1. The lease is acquired once per load, not once per split.
- `acquire_lease_at` returns no lease when the exact resolved commit no longer
  exists (for example, GC already collected it). Cache loaders treat that as
  fatal and fail closed, just like a metadata error: they never read object
  storage without the lease for the exact resolved commit (the SQL
  prefix+tail hybrid degrades to an exact scan where it can; other readers
  return the error). The error names the commit and prefix so a caller can
  re-resolve or rebuild and retry. The lease protects the load; it is not a
  guarantee that an already-collected commit can still be read from L3.
- Moving acquisition into the loader closes a race in the previous caller-side
  probe design: between "the entry is loaded, skip the lease" and the actual
  open, the entry could be evicted or replaced, and the reader would read object
  storage without a lease. Production callers therefore no longer probe
  `is_loaded_scoped` or pre-fetch text leases in reader configuration.
- Python/Daft resolve text commits without a lease (`resolve_text_index_shards`)
  and let the cache loader lease on a miss; `_sync_reader`/`_one_reader` pass the
  provider via `with_index_lease_provider`, and `_text_global_stats` no longer
  pre-fetches text leases. Vector commits keep their existing pinned checked
  read leases; that path is unchanged.
- The maintenance builder opens its base shard through the uncounted
  `open_cached_shard` and passes no provider, so a build takes no read lease. A
  pure-text Python scan still uses a per-call runtime; the text lease is dropped
  inside the cache loader, and release is fire-and-forget on the current runtime
  with the lease TTL as fallback.

### 7.2 GC interaction

- Catalog GC checks read leases and the `gc_grace_seconds` window before
  deleting a superseded generation; see [Configuration](configuration.md) for
  `gc_enabled`, `gc_grace_seconds` and `gc_keep_generations`, and
  [Index management](index-management.md) for the periodic sweep. A cached L1
  entry does not hold a lease while it is resident: warm queries do not pin
  object-store generations, so GC is not blocked by the cache.
- When a query needs to load (L1 miss), the loader's temporary lease covers the
  read. Once the load finishes and the entry is resident, later queries serve
  from L1 without a lease. L2 files are local copies and do not participate in
  object-store GC decisions.
- Deleting old generations from object storage affects neither persisted L2
  files nor queries with open mappings; L2 files are reclaimed by the shared
  LRU. After a rebuild, old splits remain until the read leases are released and
  the grace period expires.
- The L2 key contains the split id, and a new commit creates new splits, so a
  new generation never reuses an old split's cache file; old files age out of
  the shared LRU.

## 8. Resource isolation and observability

### 8.1 Internal concurrency limits

| Limit | Value | What it bounds |
|---|---|---|
| Text blocking work (`TEXT_BLOCKING`) | 8 | Statistics scans, search, `contains_any_ids`, CRC verification and index open, run via `spawn_blocking` |
| L3 split fetch (`TEXT_FETCH`) | 8 | Concurrent object-store GETs for split downloads |
| L2 fill writes (`TEXT_FILL`) | 2 | Concurrent asynchronous fills |
| Multi-split open | Bounded, 8-way buffered | Parallel split opens within one shard load |
| Live split mappings | 4096 | Mapped L2 payloads per process; overflow falls back to heap read |
| Verified-file fingerprints | 4096 | Bounded Moka of `(path, len, mtime)` records |
| 2Q admission table | 4096 | `(namespace token, prefix, commit)` counters |
| Statistics caches per shard | 64 / 64 / 256 / 1 | Inclusive / live / `live_df` / `live_base` entries |
| Cached query terms | 32 | Queries with more terms bypass the statistics caches |

These are internal resource limits, not cache capacity knobs; they do not change
the fair sharing of cache capacity. They keep cold text work from monopolizing
the shared Tokio workers or object-store connections used by vector queries.
Fills are asynchronous and run on the process-wide runtime; the query that
triggers a fill does not wait for the write.

### 8.2 Metrics

| Metric | Scope | Meaning |
|---|---|---|
| `lakesoul_index_cache_hits_total`, `lakesoul_index_cache_misses_total`, `lakesoul_index_cache_evictions_total` | L1, global | Existing shared index-cache counters |
| `lakesoul_index_cache_hits_by_kind_total{kind="text\|vector\|unknown"}`, `lakesoul_index_cache_misses_by_kind_total`, `lakesoul_index_cache_evictions_by_kind_total` | L1, per kind | Kind parsed from the first key segment; legacy or unrecognized keys count as `unknown`. Evictions count capacity or replacement evictions, not explicit invalidations. |
| `lakesoul_text_split_cache_hits_total`, `lakesoul_text_split_cache_misses_total` | Text L2 | L2 lookup hit/miss; not emitted when the cache is disabled or has no path; key mismatch, I/O `NotFound` and invalid files count as misses |
| `lakesoul_text_split_live_mappings` | Text split mappings, process gauge | Split-bundle mmap count sampled at the last cached text shard open; 4096 mapping cap unchanged; retention is bounded by the L1 LRU and mapping cap, with no TTL cleanup |
| `lakesoul_text_cache_fill_total{outcome="written\|existing\|retry\|busy\|fatal\|rejected\|dedup"}` | Text fill | One increment per fill outcome |
| `lakesoul_text_cache_fill_bytes_total` | Text fill | Bytes written by admitted `written` fills only |

- These counters count cache accesses, not logical queries: one SQL, PG or ES
  query can access L1 or L2 more than once (for example, statistics then
  search). T10 used access counts in its hit-rate table for that reason.
- L1 has no namespace dimension and no per-kind quota; the per-kind split is for
  observability only. `IndexDiskCache::used_bytes_in(namespace)` reports only
  this process's tracked bytes in that namespace.
- With `LAKESOUL_VECTOR_SEARCH_PROFILE` set, the process prints
  `[cache] hit/miss` (entry bytes and capacity) and `[cache] l2 hit/miss` (cache
  key and capacity) lines.
- Namespace-level metrics and cross-process L2 accounting are gaps (§10).

### 8.3 Configuration and sizing

| Variable | Default | Role |
|---|---|---|
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | Unified disk cache root; the shared index cache is `<root>/index-cache` with `segments`, `pk` and `text` namespaces. Must be writable with sufficient capacity; an absolute path is recommended in production |
| `LAKESOUL_CACHE` | unset | `0`/`false`/`off` disables L1 and all disk cache tiers (including text L2); unset enables the default configuration |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` | Shared L2 budget for vector segments, the PK locator and text splits; `0` disables L2 |
| `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` | `64MiB` | Target bundle size of one immutable split for ordered non-CDC text builds; accepts bytes or `KiB`/`MiB`/`GiB`; `0` disables rotation. CDC and unordered fallback builds stay single-split |
| L1 adaptive budget | 40% of machine/cgroup memory, clamped to 1–32 GiB | The cluster (loaded shard) pool is 90% of it and is the L1 capacity; override with `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` |
| `LAKESOUL_VECTOR_SEARCH_PROFILE` | unset | Set to print L1/L2 hit/miss diagnostics |
| `LAKESOUL_TEXT_SPLIT_CACHE_DIR` | removed | Old dedicated text cache; warned about once and ignored |
| `LAKESOUL_INDEX_SSD_DIR` | ignored | Old index cache directory; index caches now live under `LAKESOUL_CACHE_PATH` |

**Sizing guidance**

- L1 capacity must cover the private heap of hot vector entries and the covered
  text splits (view, prepared-reader estimates, heap-backed L2 hits or L3
  bundles, mutation chains, 128 KiB per shard), or the split target must be
  smaller. L1 has a hard single-entry limit: an entry larger than the whole L1
  budget serves the current query but is never inserted (§4.2). With Phase 1
  multi-split builds, L1 pins the largest remaining splits while they fit, and
  any split that does not fit stays uncached (U). For example, with the default
  64MiB target, MS MARCO's 12 splits are fully covered at L1=500MiB/L2=2GiB,
  L2=1GiB or L1=2GiB/L2=0, while L1=500MiB/L2=0 pins eight splits and leaves
  four U (partial speed-up, not cache-off speed; §9.3).
- L2 capacity (`LAKESOUL_INDEX_SSD_BYTES`) must cover hot vector segments + hot
  text splits + the PK locator. A single split cache file must fit within half
  the budget; L2 takes the largest eligible splits first, and splits that do not
  fit are pinned in L1 or left U. To cache a split in L2, size
  `LAKESOUL_INDEX_SSD_BYTES` to at least twice its cache file length (with the
  default 1 GiB budget, a split cache file above 512 MiB is not cached).
  `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` controls how large splits become; 64–128MiB
  is the supported range, and targets below 1MiB make L2 payloads heap-loaded
  instead of mmap and are not recommended. The loader bypasses the cache only
  when the P/S/U planner covers no split or less than one eighth of the shard's
  bytes (§5.2). Setting `LAKESOUL_INDEX_SSD_BYTES > 0` also enables the PK
  locator, whose sparse predicate fallback is described in §5.5; its budgets
  share the same pool.
- Text capacity is never configured separately. If both hot sets exceed the
  shared budget, increase the existing budget or split processes.
- `LAKESOUL_CACHE=0` disables both layers. To reduce disk usage while keeping
  the cache, lower `LAKESOUL_INDEX_SSD_BYTES` or clean the shared directory when
  idle; do not delete directories while a process is using cached files.

## 9. Performance and validation

The cache-design baseline is T10-6 in
[Benchmarks](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement):
on 2026-12-30 the pre-Phase-1 code was re-run on all five T10 datasets with an
L1/L2 cache-size sweep. Phase 1 multi-split measurements on the same datasets
are summarized in [§9.3](#93-cache-granularity-and-future-directions). The
earlier 2026-12-29 matrix and the intermediate SciFact-only recheck (T10-3) are
kept there as historical cache-build results; they predate strict 2Q, the
per-split half-budget, the L1 single-entry hard limit, the uncached-loader
bypass and the PK-locator sparse predicate fallback.

### 9.1 Final five-dataset cache-size results (T10-6)

T10-6 is the **pre-Phase-1 single-split baseline**; Phase 1 results are in
§9.3. All five datasets (`scifact`, `trec-covid`, `t2retrieval`, `msmarco-passage`,
`mmarco-zh`) were measured with the same initial single-split index over real
MinIO and four entries (Python native, DataFusion SQL, `pg_endpoint`, ES
gateway). Runs were strictly serial, one dataset/config/entry process at a time.
The default configuration is L1=500MiB / L2=2GiB; `off` is `LAKESOUL_CACHE=0`
(every query re-reads the `.split` from MinIO).

| Dataset | Initial split | Default ID-only speedup (native/SQL/PG) | ES at default | Best ID-only speedup |
|---|---:|---:|---:|---:|
| SciFact | 1.4MiB | 1.66–1.89× | 1.10× | 1.70–1.90× |
| TREC-COVID | 27.7MiB | 2.32–5.04× | 1.51× | 2.35–5.04× |
| T2Retrieval | 57.0MiB | 12.54–17.69× | 1.26× | 12.64–17.81× |
| MS MARCO | 656.7MiB | 23.43–43.10× | 3.22× | 23.53–43.10× |
| mMARCO-zh | 721.3MiB | 36.43–65.50× | 3.25× | 36.69–65.50× |

- **Every cacheable configuration improves every entry.** Cacheable
  configurations (L1 can hold the shard's heap form, or L2 can hold a split and
  the filled entry fits L1) all achieve >1×; ES also improves on every cacheable
  configuration. The complete per-entry QPS/p50 tables are in
  [Benchmarks T10-6](benchmarks.md#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement).
- **Uncacheable configurations are at off speed.** When L1 is below
  `sum(split.file_size)` and no split fits the L2 half-budget, cache-on measures
  0.95–1.04× of off (within run/query noise) and offers no acceleration. This is
  the physical boundary: a cache gain requires a tier that can retain the shard.
  At the default budget the 8.8M splits are cacheable through L2 even though
  their heap form exceeds L1=500MiB.
- **ES regression fixed.** The old L2-on ES regression (TREC-COVID 0.73×,
  T2Retrieval 0.89×) came from the PK locator's random row-id take on `pk IN`
  candidate verification, not from the text cache. The predicate sparsity
  fallback (§5.5) fixes it; T10-6 ES improves on every cacheable configuration,
  though HTTP, DataFusion candidate fetch and verification still keep ES gains
  below ID-only entries.
- **Parity.** Every cache configuration/mode matched its entry's `off` results
  query-by-query (100% exact-order and set-equal): SciFact 300/300, TREC-COVID
  50/50, T2Retrieval 100/100 (ES 20/20), MS MARCO 50/50 (ES 20/20), mMARCO-zh
  50/50 (ES 20/20). ES-vs-native ordering still differs because of the gateway
  BM25/IDF and candidate-set differences noted in T9.
- **Small/medium speedup ceiling.** Fixed query overhead caps the gain: e.g.
  TREC-COVID native cached p50 ≈13.0ms vs off 31.6ms (about 2.4× upper bound).
  10×+ gains appear where `off` pays a repeated whole-split read/open
  (T2Retrieval, MS MARCO, mMARCO-zh).

### 9.2 Method, coverage and limits

- **Method.** Each dataset had one initial single-split index built with
  `build_text_index()` (and one ES table); only the L1/L2 budgets changed. L1 is
  controlled by `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES`, L2 by
  `LAKESOUL_INDEX_SSD_BYTES`. `off` = `LAKESOUL_CACHE=0`; `cold` starts from an
  empty L2 directory; `warm1` is a fresh worker process on the same L2 directory;
  cold runs wait for the asynchronous 2Q fill to settle before timing. Query
  counts are SciFact 300, TREC-COVID 50, T2Retrieval 100, MS MARCO 50 and
  mMARCO-zh 50 (ES 20 on T2Retrieval, MS MARCO and mMARCO-zh).
- **Coverage.** L1 sizes 1MiB/16MiB/500MiB/2GiB and L2 sizes
  0/1MiB/8MiB/256MiB/2GiB. SciFact, TREC-COVID and T2Retrieval run all 11
  configurations; MS MARCO and mMARCO-zh run 6 (`off`, four representative
  cacheable configurations and uncacheable `L1=500MiB/L2=0`), because small L2
  sizes cannot hold their 656.7/721.3MiB splits and are covered by the smaller
  datasets. Do not read the 8.8M results as an 11-configuration sweep.
- **Limits.** One bucket, one process, sequential queries per entry; no
  concurrent writes/maintenance, no multi-process shared L2, no high-churn or
  many-shard runs. L1 hit rates are high by construction, and absolute QPS is not
  comparable across entries (ES includes HTTP and candidate fetch/verification)
  or to T8/T9 (different build path, cache state, query sampling and data-file
  count).
- **Build scope.** T10-6 measures the final **pre-Phase-1** behavior: strict 2Q,
  per-split half-budget, L1 single-entry hard limit, uncached-loader bypass,
  ineligible splits skipping L2 lookup, and the PK-locator predicate sparsity
  fallback. T10-3 and the old T10 tables remain historical and predate these
  changes; Phase 1 multi-split behavior is measured separately in §9.3.

### 9.3 Cache granularity and future directions

The cache unit for payload caching remains the **immutable split**: one `.split`
object is one L2 cache file and one per-split L1 entry (plus a small shard view),
and a split's payload is either cached or not. In the pre-Phase-1 T10 baseline
the initial single splits were 1.4MiB (SciFact), 27.7MiB (TREC-COVID), 57.0MiB
(T2Retrieval), 656.7MiB (MS MARCO) and 721.3MiB (mMARCO-zh); Phase 1 rotates
ordered builds at a 64MiB target, producing 1/2/2/12/13 splits respectively.
Whole-split payload caching keeps the I/O and metadata path simple (one
whole-object GET on a cold miss, one cache file, one mmap/open, no per-block
index metadata) and makes admission rules easy to reason about: a split must
fit half the shared L2 budget (or be reopened from an L2 mmap entry that fits
L1), and an entry above the L1 budget is never inserted. When neither tier can
hold a split, it is left uncached and read from L3. Phase 1 adds deterministic
P/S/U placement and per-split entries (below); payload-level partial/range
caching is still future work.

**Measured split contents.** A split bundle contains separate Tantivy files.
For a T10 configuration (`with_positions=false`, `stored=false`), a TREC-COVID
split was 87.9% `.idx` (posting lists), 8.5% `.term` (term dictionary), 2.4%
`.store`, 1.2% `.fieldnorm` and almost no `.pos`/`.fast`. In a
`with_positions=true` sample, `.pos` was 43.5%, `.idx` 36.5% and `.term` 18.9%.
For T10-style indexes, separating stored payload or positions therefore does not
shrink the main bytes: the posting file dominates. With the default
positions-on configuration, positions are a large optional part that plain BM25
queries do not need.

**Vector analogy and the physical boundary.** A vector query probes only
`nprobe` clusters/segments, so cluster metadata can stay in L1 while only a
small fraction of segments is touched. An exhaustive BM25 query is different:
it needs the query-term postings and field norms from every split, plus stored
fields/PK columns for the top-k documents; it does not read postings of other
terms or stored fields of non-top-k documents. Text therefore gets selectivity
from term/block-level offsets, not from cluster-level metadata. Keeping only
metadata/statistics in L1 cannot remove the per-query read of the ranking bytes
for a 656.7MiB shard under L1=500MiB/L2=0: those files are dominated by posting
payload, and without an L2 file there is no local payload tier to page in
lazily. Pinning a deterministic subset of splits in L1 can still save the I/O
of that subset (partial acceleration, below), but uncovered splits are still
read from L3. Conversely, when L2 is on, the mmap-backed L2 cache file already
gives kernel page-cache laziness and the reopened L1 entry is small (about
133KiB heap for the 8.8M split); that is why the 8.8M datasets already reach
nearly the same 23–65× at L1=1MiB/L2=2GiB as at L1=500MiB/L2=2GiB. The
remaining large-budget boundary in the pre-Phase-1 baseline came mainly from
the per-split L2 half-budget: with L2=1GiB, the 656.7/721.3MiB single splits
exceeded half the budget and were not cached at all.

**Implemented Phase 1: multi-split writing, per-split L1/L2 and P/S/U placement.**
A strict primary-key-ordered build now rotates into immutable splits at a
configurable target (`LAKESOUL_TEXT_SPLIT_TARGET_BYTES`, default 64MiB; 0
disables rotation). Splits of one build carry a shared build id, part index and
key bounds; coverage, CDC and mutation proofs validate complete build groups,
so multi-split commits keep the existing exact-cover/index-only safety rules.
Legacy single-split catalog entries remain valid. Unordered fallback builds and
CDC builds (full rebuild and delta) still publish one split.

The shard cache is now a small **view entry** (split descriptors, placement,
mutation chain and statistics caches) plus **one keyed L1 entry per split**.
Placement is deterministic from the cache budgets: L2 first receives the
largest eligible splits (single-split half-budget rule), the remaining splits
are pinned in L1 while they fit alongside the view and L2 entries, and any split
left over is deliberately uncached (U) and read from L3 on every query. Covered
splits are either full (P∪S = all splits, across L1, L2 or both) or partial
(P∪S non-empty, rest U; coverage below one eighth falls back to bypass). S
splits use the existing 2Q fill and mmap reopen, and a fill invalidates only
that split's L1 entry. **Read-time composition (Phase 1.5, below)** replaces
the earlier per-split search: a multi-split shard always composes one
shard-wide `Index`/`Searcher` at read time, so no per-split top-k
truncation/merge remains.

**Pre-composition Phase 1 measurements (historical, 2026-12-30).** These
numbers were measured before read-time composition, when multi-split shards
ran independent per-split searches. On T10 (64MiB target, plain BM25 queries,
non-CDC shared tables):
SciFact stayed at 1 split; TREC-COVID and T2Retrieval produced 2 splits; MS
MARCO produced 12 splits (718.3MB total, +4.3% vs the single split, build
122.3s) and mMARCO-zh 13 splits (802.5MB, +6.1%, build 324.4s). Every cached
configuration matched cache-off results query-for-query in exact order and as a
set. MS MARCO native QPS: L2=2GiB 53–54 (was 29–30), L1=2GiB/L2=0 53.8 (was
29.8), L2=1GiB 54.3 (previously bypassed at ~1.3), L1=500MiB/L2=256MiB 54.0
(Full coverage), L1=500MiB/L2=0 6.4 (previously bypassed at ~1.3). mMARCO
followed the same pattern (L2=2GiB ~70 vs 44; L2=1GiB ~69 vs 1.2 bypass;
L1=500MiB/L2=0 4.7 vs 1.2). Cache-off improved too (MS MARCO 2.3 vs 1.3 QPS,
mMARCO 2.1 vs 1.2). When an uncached split remains, its L3 fetch bytes and
latency dominate: on mMARCO, L1=256MiB/L2=512MiB left one 31.8MB U split and
reached 28 QPS versus 70 when full; L1=500MiB/L2=256MiB also left one U split,
but it was 63.8MB (the largest-first L2 selection had already picked a 33.1MB
split), and QPS fell to 11.1; L1=128MiB/L2=512MiB left three U splits (about
153MiB) and reached 7.4. Small datasets were flat or faster; SciFact stayed
within ±4%.

**Future directions (not implemented in Phase 1).** A shard whose complete
split set fits L2 should still use the full-split L2 mmap path: kernel page
cache already gives lazy loading with fewer object-store requests. Two further
stages remain proposals:

1. **Lazy range directory.** Use Tantivy's per-term `postings_range` /
   `positions_range` and a lazy read-only `Directory`: keep term dictionary,
   field norms, fast fields and metadata in L1, fetch only the query terms'
   posting ranges (positions only for phrase queries, stored fields only when
   requested). This reduces U's L3 reads to query-term posting ranges and is the
   route to go beyond the pinned subset when L1 is small or L2 is absent; its
   benefit depends on how much of `.idx` a query actually touches and must be
   measured before enabling.
2. **Block-level reads inside long posting lists and L2 block caching**, only if
   measurements justify the extra complexity.

Phase 1 keeps CDC tables (including the CDC table used by the ES gateway
benchmark) on single-split indexes, so they do not yet gain the multi-split /
L2=1GiB behavior; dedicated ES/CDC work is deferred. Known Phase 1 boundaries
also include: the largest-first greedy placement is not an optimal packing and
can leave a larger U split than a better L2 subset would; split targets below
1MiB make L2 payloads heap-loaded instead of mmap and are not recommended; the
planner reserves the loaded mutation chain's estimated heap on a view L1 miss,
which consumes L1 placement budget and can reduce how many splits fit. Phase
1.5 removes the per-split ranking boundary within a shard; explicit syntax
across multiple hash buckets intentionally keeps shard-local statistics.
Internal design notes and detailed benchmark captures are kept with the
development records outside the repository; this page summarizes the
implementation, measurements and known boundaries.

**Phase 1.5: read-time shard composition (implemented 2026-12-31).** A
multi-split shard now always composes all split segments into one shard-wide
Tantivy `Index`/`Searcher` at read time; there is no environment switch or new
user parameter, and the single-split path is unchanged. A multi-split split
entry keeps only its immutable `SplitBundle` (no per-split `PreparedTextIndex`).
For Full placement the shard view may retain one composed reader only when the
planner's conservative L1 admission check fits: view base + loaded mutation
chain's estimated heap + composed-reader estimate + all split-entry fixed
estimates + the charged payloads of L1 splits and small (≤1 MiB) L2 splits
counted twice (view + split entry). Otherwise the placement stays Full with
cached split entries, but each query builds a transient composed reader and
drops it. For a mutation-backed shard, on a view L1 miss the mutation chain is
loaded first under the same lazy read lease and the planner reserves its actual
`estimated_heap_bytes()`; a warm view L1 hit skips both the planner and the
mutation-sidecar read. When retained, the reader is tied to the current bundle
allocations: an L2 fill/reopen or an L1 eviction/reopen produces new bundles,
and the next
query rebuilds and replaces the reader, releasing the old reader and its
mappings instead of serving a stale snapshot. For a retained reader, concurrent
cold composed builds are serialized per view snapshot: one query builds while
others wait and share that reader. Cold, Partial and Bypass placements, and
placements whose reader was not admitted, use a per-query transient composed
reader. Cache budgets, 2Q, P/S/U, commit admission and restart rules
are unchanged. The shared payload remains conservatively double-counted, so
memory is not under-counted, but tight L1 budgets may disable composed-reader
caching.

BM25 statistics and top-k are now shard-wide for every query syntax. Within one
hash-bucket shard, the old per-split ranking/score drift is gone. On
mutation-backed or exclusion-filtered shards, plain queries use
live/exclusion-aware statistics, and explicit term/phrase/boolean/boost nodes
also use caller-supplied or internally computed shard-wide live/exclusion-aware
statistics; this removes pre-/post-compaction score drift for those nodes.
Tantivy 0.26's `PhrasePrefixQuery` ignores the external
`Bm25StatisticsProvider` and scores from the searcher, so short phrase-prefix
BM25 still uses the shard-wide inclusive searcher corpus (hits are still
mutation/exclusion filtered); rare short-prefix residuals also come from
per-segment `max_expansions` and tie handling, not per-split BM25 statistics.
Plain queries on SQL/Python/ES still use cross-shard global/live statistics
(the direct multi-shard benchmark uses merged live statistics). Explicit syntax
intentionally keeps shard-local statistics across multiple hash buckets (no
cross-bucket global stats for explicit), so it can still differ from a single
global index by design.

Measured with reduced split targets to exercise multi-split composition:
SciFact (5,183 docs, 39 splits at 128KiB), TREC-COVID (171,332 docs, 9 splits at
8MiB), T2Retrieval (118,605 docs, 21 splits at 8MiB) and MS MARCO 1M (9 splits
at 16MiB). Plain qrels match the single-index exact baseline. SciFact plain qrels are Recall@10
0.7909 / DCG@10 0.6978 / nDCG@10 0.6611, and exact top-k recall is 0.9982 across
2,100 plain+explicit queries; TREC-COVID plain nDCG@10 is 0.5710. Warm-cache
QPS is ~942 on TREC-COVID versus 481 for its single-split baseline, ~551 on
T2Retrieval and ~667 on MS MARCO 1M. The benchmark reports `recall_at_10`,
`dcg_at_10`, `ndcg_at_10` (IDCG@10), `recall_at_100` and `mrr_at_10`.
Cache-off and Partial placement remain slower for tiny splits because every
query opens all segment readers. The 8.8M T10 matrix and the full four-entry
matrix were not re-run with read-time composition.

### 9.4 What tests and benchmarks do and do not cover

The cache modules have unit tests for the contracts on this page: concurrent
same-commit single-flight, older-commit readers not evicting or replacing newer
entries, loader error isolation, invalidation waiting for an in-flight load,
keyed header/key/length/truncation rejection, mapping-backed payloads with lazy
per-file CRC, fill-lock exclusivity and stale takeover, existing-file reuse,
corrupt-file replacement, oversized L1 entries served without insertion, and
L1/L2/fill metric counters. Phase 1 adds build-group coverage/CDC/mutation
proofs, P/S/U planner invariants, per-split 2Q/fill and keyed L1 caches,
multi-split exact-order parity against cache-off, and group-aware proof call
sites. Phase 1.5 adds read-time composed-shard parity tests, reused composed
readers and rebuild/release checks after L2 reopen or L1 eviction, and
benchmark qrels/fidelity metrics. The hardening round adds explicit
live/exclusion-aware statistics tests (including excluded primary keys),
loaded mutation-heap planner accounting and composed-cache admission tests,
concurrent cold composed-build sharing, and a
warm view L1 hit reusing preloaded mutation state without re-reading the
sidecar or re-acquiring a lease. The `lakesoul-io` text unit and e2e suites
were run under default, cache-off, 1MiB/2GiB, 64KiB/2GiB, 500MiB/L2-off and
16MiB/256MiB budgets; the DataFusion text suite was run under default,
cache-off, 1MiB/2GiB, 500MiB/L2-off and 16MiB/256MiB, and also passes with a
forced 4KiB split target.

Gaps remain: the ES/CDC multi-split optimization is deferred (the ES benchmark
table uses CDC and therefore stays single-split); there is no concurrent
multi-query throughput or mixed vector+text benchmark for multi-split shards;
64MiB vs 128MiB targets were not A/B tested on T10; mutation-heavy multi-split
shards were not benchmarked; no multi-process shared-L2 measurement exists;
keyed-container validation cost and lazy-lease QPS benefit were not measured
separately; the 8.8M T10 and full four-entry matrices were not re-run with
read-time composition; and Phase 2 lazy range reads are not implemented. See
[Benchmarks](benchmarks.md) for the complete tables, sampling and known issues.

## 10. Implementation boundaries and open limitations

- **Hybrid retrieval is not wired.** `RetrievalSnapshot` /
  `RetrievalSnapshotKey` (`index/snapshot.rs`) defines a shared boundary (TTL
  capped at 60 s, 2 snapshots per table / 8 global, `ensure_valid` checks expiry
  and leases, store identity in the key, leases dropped outside the lock), but
  it has no production caller and is not part of the hybrid query plan. Current
  vector and text queries still resolve and lease their indexes independently;
  candidate-union exact re-read once is future work.
- **No per-kind quota or namespace metrics.** L1 is a shared Moka pool with
  TinyLFU admission; L2 is a shared byte LRU. There is no per-kind quota or
  priority. L1 hits/misses/evictions can be split by kind, but there is no
  namespace dimension and no L2 namespace metric; `used_bytes_in(namespace)`
  reports only this process's tracked bytes.
- **Shared hot sets can exceed the budget.** If vector and text hot sets
  together exceed the shared L1 or L2 budget, no admission strategy keeps both
  at full QPS; increase the existing capacity or separate processes or
  deployments. Per-kind isolation is not a cache setting.
- **L2 accounting, cleanup and adoption are per process.** Multiple processes
  sharing a cache directory do not share `used_bytes`, each runs its own
  startup cleanup/adoption, and total disk usage can exceed one process's
  `LAKESOUL_INDEX_SSD_BYTES`. The cross-process `.lock.tmp` coordinates only
  the write of one split; cold misses can still download the same split once
  per process, and stale-lock takeover has a TOCTOU window that can briefly
  double-write (unique temp names plus atomic rename, so no corruption). Startup
  cleanup removes `.tmp` files (including `.lock.tmp`) older than one hour;
  younger abandoned locks are handled by the 10-minute stale rule. Cleanup
  concurrent with queries has a brief re-download window.
- **L1 accounting is approximate, with a hard single-entry limit.**
  Prepared-reader estimates, mutation estimates and the fixed 128 KiB statistics
  reservation are approximations; payload bytes follow the actual backing.
  Multi-split Full placements add the composed-reader estimate and conservatively
  double-count shared payload (view + split entry) plus the loaded mutation
  chain's estimated heap in the admission check; tight L1 budgets may therefore
  keep split entries but disable composed-reader caching. An
  entry whose reported `memory_bytes()` exceeds the L1 budget is served to the
  current query but is not inserted, so it cannot evict resident entries or make
  the nominal budget meaningless; it reloads on every access and logs a warning
  (§4.2). Size L1 for hot shards, or split shards.
- **Old-commit/L2-mapping retention has no TTL cleanup.** View/split L1 keys
  include the commit; old commits are reclaimed only by the Moka LRU and the
  4096-mapping cap. L2 eviction only unlinks files, so blocks pinned by live
  mappings remain until the mapping drops. `lakesoul_text_split_live_mappings`
  samples the mapping count at the last cached text shard open; there is no
  per-commit/TTL cleanup or L2-eviction subscription.
- **Uncacheable shards bypass the cache.** When no split fits the L2 half-budget
  and the shard's minimum heap footprint exceeds L1, the text loader calls the
  same direct loader as cache-off with unchanged lease handling; cache-on does
  not run slower than cache-off for a shard neither tier can retain (§5.2).
- **Mapped-file verification trusts a fingerprint.** A large mapped cache file
  is fully verified once per process while its `(path, length, mtime)`
  fingerprint is unchanged; external tampering that keeps length and mtime is
  not detected on later loads. The low-level `SplitBundle` API verifies mapped
  files lazily per file on first access, and corruption found during that access
  makes that query fail. Per-hit full CRC for large files is intentionally
  traded for reload latency.
- **Opaque stores do not share L2 across processes.** Stores without a reliable
  backend identity use `v1|mem:<token>`; isolation is safer than sharing a
  persistent key, but a restart cannot reuse their L2 entries. The parser
  recognizes known LakeSoul wrappers; other wrappers or stores without an
  identity registered at construction fall back to opaque identity.
- **Path hash collisions are handled, not eliminated.** The L2 path uses 64-bit
  FNV-1a. A collision is a miss (or busy on fill) that preserves the other key's
  file; it cannot read the wrong split, but colliding keys can refetch
  repeatedly. The hash is not cryptographic.
- **Builder and worker boundaries.** The maintenance builder uploads splits but
  does not write or tee-warm L2; its base open calls `open_cached_shard` with no
  lease provider and takes no read lease (GC grace and maintenance coordination
  protect the build reader). A process that searches a one-shot small shard only
  once never reaches 2Q and writes no L2; strict 2Q has no over-budget L1
  exception, so a shard above the L1 budget also fills only on the second
  logical search access. A split above half the L2 budget is never filled; when
  neither L1 nor the L2 half-budget can retain a split, the loader takes the
  uncached path. A process that exits immediately loses its L1 and any unfinished
  fills.
- **Lease edge cases.** `acquire_lease_at` returns no lease when the resolved
  commit is already gone; cache loaders fail closed instead of continuing
  without one (the SQL prefix+tail hybrid degrades to an exact scan where it
  can). A pure-text Python scan keeps its per-call runtime; text lease release
  is fire-and-forget with TTL fallback, while vector commits keep pinned
  checked read leases. L1 residency does not pin leases, so warm queries do not
  block GC.
- **Legacy inputs.** The removed standalone text split cache directory is no
  longer read; a legacy `LAKESOUL_TEXT_SPLIT_CACHE_DIR` is warned about once and
  ignored, and `LAKESOUL_INDEX_SSD_DIR` is ignored. A file in the shared `text`
  namespace without the `LSXC` header (for example, an interrupted write or a
  non-cache file) fails header validation and is invalidated and refetched.
  Old-format splits and splits built with another CDC change column still fall
  back to exact verification; the cache does not change proof or visibility
  rules.
- **Statistics cache and process-local state.** Errors are not cached, so a
  failed statistics query recomputes on retry; queries with more than 32 terms
  and the exclusion-aware statistics path are not cached. The 2Q admission table
  is bounded, and clearing it forgets history only. Process-local admission and
  in-flight mutexes recover from poisoning.
- **Measurement limits.** T10-6 is the pre-Phase-1 five-dataset measurement; it
  is a single-bucket, single-process, sequential-query run with no concurrent
  writes or maintenance. The 8.8M datasets ran 6 configurations rather than 11
  (small L2 sizes are covered by the three smaller datasets), and only initial
  single-split indexes were measured. Phase 1 multi-split results are in §9.3.
  Vector-only interference, high churn and
  multi-process shared L2 remain unmeasured. ES numbers are not the same
  workload as ID-only entries and are not a guarantee for candidate-heavy
  workloads. T10-3 and the old T10 tables predate the strict-2Q, half-budget, L1
  hard-entry-limit, uncached-bypass and PK-locator changes.
- **ES gateway scope.** The cache covers retrieval and lease acquisition;
  `_search` still pays HTTP, candidate fetch and verification. Candidate row
  fetch is still a DataFusion `pk IN (...)` filter; when L2 is enabled it also
  enables the PK locator, and the sparse-predicate fallback in §5.5 keeps dense
  candidate sets on the regular scan path so cache-on does not slow that fetch
  down. The cache does not add an index-only or verification-skipping fast path
  to the gateway. T10-6 measured ES after the fallback: every cacheable config
  improves, though HTTP, candidate fetch and verification still keep ES gains
  below ID-only entries; the old T10 ES numbers predate the fallback.
- **L2 eviction algorithm.** L2 is currently a shared LRU with L1-level 2Q
  admission. If hot text/vector competition still causes QPS jitter, the next
  step is a better scan-resistant shared policy (for example, S3-FIFO/TinyLFU
  style) applied to all namespaces, not per-kind quotas.

### Source index

| Area | Where |
|---|---|
| L1 shared cache, commit admission, single-entry hard limit, L1 metrics | `rust/lakesoul-io/src/index/cache.rs` |
| Text shard loader, L2 integration, 2Q fill, uncached bypass, fill lock, L2/fill metrics | `rust/lakesoul-io/src/text/search.rs` |
| Lease provider trait | `rust/lakesoul-io/src/index/lease.rs` |
| Reserved retrieval snapshot | `rust/lakesoul-io/src/index/snapshot.rs` |
| Store scope and disk identity | `rust/lakesoul-io/src/cache/store_namespace.rs` |
| Split bundle, keyed cache container, CRC and mapping policy | `rust/lakesoul-text/src/split.rs` |
| Shared L2 LRU, cleanup/adoption, FNV path hash | `rust/lakesoul-vector/src/index_disk.rs` |
| PK locator shared L2 namespace and predicate sparse fallback | `rust/lakesoul-io/src/pk_locator.rs` |
| Adaptive L1 budget and cache environment parsing | `rust/lakesoul-vector/src/cache_config.rs` |
| Store identity registration and page-cache bypass | `rust/lakesoul-io/src/object_store.rs` |
| SQL executor: batched resolve and lazy leases | `rust/lakesoul-datafusion/src/datasource/file_format/text_search_exec.rs` |
| ES gateway: lazy leases and supplied statistics | `rust/lakesoul-es-gateway/src/search.rs` |
| Python/Daft text paths and `CatalogTextLeaseProvider` | `python/src/reader.rs`, `python/src/index.rs` |
| Maintenance builder base open (no lease, no L2 write) | `rust/lakesoul-io/src/text/builder.rs` |
| Exact-commit lease acquisition | `rust/lakesoul-metadata/src/index_catalog.rs` |

## Next

- [Overview](overview.md)
- [Quickstart](quickstart.md)
- [API reference](api.md)
- [Architecture and cache](architecture.md)
- [Configuration](configuration.md)
- [Index management](index-management.md)
- [Benchmarks](benchmarks.md)
