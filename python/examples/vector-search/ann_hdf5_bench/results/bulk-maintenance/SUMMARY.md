# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 14:27:05
- environment: bulk-maintenance runs: deep 1M with index-generation GC; glove full with vector_index_maintenance=deferred plus one explicit maintenance pass
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| deep | large | 96 | IP | 1000000 | 256 | 16 | 32009.9 | 1623.4 | 27651.2 | 3.31 | 0.939 | 3.38 | 0.908 | 4373.7 | 3.43 | 0.908 |
| glove | large | 200 | IP | 1183514 | 256 | 16 | 27044.9 | 1882.0 | 26485.2 | 3.78 | 0.825 | 182.91 | 0.798 | 10453.8 | 3.9 | 0.84 |
