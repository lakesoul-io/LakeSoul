# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 13:42:25
- environment: full-scale runs: complete GloVe/GIST training sets, 1M of DeepImage-96, 50k-row commits
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 1000000 | 256 | 16 | 2933.4 | 12492.7 | 3202.6 | 248.95 | 0.938 | 469.5 | 0.911 | 60652.3 | 24.05 | 0.947 |
| deep | large | 96 | IP | 1000000 | 256 | 16 | 32075.2 | 1670.2 | 25929.0 | 3.25 | 0.946 | 3.33 | 0.924 | 4655.7 | 3.55 | 0.924 |
| glove | large | 200 | IP | 1183514 | 256 | 16 | 15968.5 | 2819.1 | 15699.7 | 3.96 | 0.809 | 4.81 | 0.796 | 19889.1 | 4.62 | 0.796 |
