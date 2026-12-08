# ann-benchmarks upsert / compaction benchmark

- generated: 2026-11-29 10:41:04
- environment: local filesystem + PostgreSQL , loadavg 1.46, base=50000, batch=2000, rounds=5, queries=200
- search: index rerank, top-10, serial latency; recall@10 vs local brute force
- upsert: half overwrite + half append per batch; inline index maintenance included
- compaction: `table.rebuild_vector_index()` full retrain + re-encode
- metric: GIST = L2 on raw vectors; DeepImage/GloVe = IP on unit-normalised vectors (== cosine)

| dataset | group | dim | metric | base | nlist | nprobe | load rows/s | upsert p50 ms | upsert rows/s | search p50 ms (after load) | recall@10 (after load) | search p50 ms (after upserts) | recall@10 (after upserts) | rebuild ms | search p50 ms (after rebuild) | recall@10 (after rebuild) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gist | large | 960 | L2 | 50000 | 256 | 16 | 2234.8 | 821.3 | 1650.3 | 5.64 | 0.92 | 5.62 | 0.88 | 3264.1 | 5.77 | 0.88 |
| gist | small | 960 | L2 | 50000 | 64 | 8 | 2923.8 | 637.4 | 2929.8 | 5.31 | 0.932 | 5.46 | 0.925 | 1839.7 | 5.58 | 0.925 |
| deep | large | 96 | IP | 50000 | 256 | 16 | 6226.1 | 465.9 | 4133.3 | 2.84 | 0.949 | 2.92 | 0.931 | 789.2 | 2.86 | 0.931 |
| deep | large | 96 | L2 | 50000 | 256 | 16 | 6432.4 | 475.3 | 4103.7 | 2.8 | 0.947 | 2.85 | 0.932 | 734.7 | 2.94 | 0.932 |
| deep | small | 96 | IP | 50000 | 64 | 8 | 10560.6 | 222.8 | 8995.5 | 2.63 | 0.946 | 2.8 | 0.946 | 406.8 | 2.76 | 0.946 |
| deep | small | 96 | L2 | 50000 | 64 | 8 | 10461.7 | 214.1 | 9250.6 | 2.66 | 0.942 | 2.81 | 0.941 | 397.2 | 2.8 | 0.941 |
| glove | large | 200 | IP | 50000 | 256 | 16 | 5476.3 | 478.2 | 3712.1 | 3.34 | 0.792 | 3.43 | 0.783 | 1248.0 | 3.24 | 0.783 |
| glove | large | 200 | L2 | 50000 | 256 | 16 | 5215.0 | 503.9 | 3703.5 | 3.38 | 0.732 | 3.38 | 0.717 | 1081.0 | 3.37 | 0.717 |
| glove | small | 200 | IP | 50000 | 64 | 8 | 8169.3 | 255.0 | 6963.6 | 3.01 | 0.8 | 3.17 | 0.796 | 545.4 | 3.16 | 0.796 |
| glove | small | 200 | L2 | 50000 | 64 | 8 | 8307.2 | 257.6 | 7587.5 | 3.08 | 0.756 | 3.17 | 0.762 | 565.1 | 3.18 | 0.762 |
