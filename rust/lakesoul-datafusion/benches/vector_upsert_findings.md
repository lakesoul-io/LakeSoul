# 向量 upsert 优化与验证结果

本地最终 C 版本完成 3 对正式 A/B：33 轮完整 `execute_upsert` 总延迟的配对降幅中位数 **24.705%**；第 33 轮稳态单查询吞吐提高约 **4.3–4.6 倍**，recall 配对差值均为 0，最新逻辑行校验全部通过。首查延迟未改善。本结论限定于本次 Vortex 合成数据及资源配置。

S3 最终 C 也完成 3 对比较：**相同显式 writer/metadata + index 流水线**的总延迟下降中位数 **89.796%**，索引阶段下降 **90.127%**。S3 查询使用每模式 32 次稳态调用的资源 guard，结果不冒充完整 Rust API 延迟，也不与本地 200 次调用合并。

A 为原始生产源码，B 为六个核心文件的写入优化，C 在 B 上增加 reader 上下文和已解析索引视图统计复用。最终 C 分析文件仍用 `A`/`B` 列名，其中 `B` 列实际对应 C。构建及相同 harness SHA 见 [A 凭据](</home/zhibin/LakeSoul/.git/upsert-perf/baseline-final-binary.json>)、[B 凭据](</home/zhibin/LakeSoul/.git/upsert-perf/candidate-validated-binary.json>)、[C 凭据](</home/zhibin/LakeSoul/.git/upsert-perf/candidate-reader-reuse-binary.json>)。

## 已完成结果

每对降幅 = `1 - 候选33轮总耗时 / 原始33轮总耗时`，再取三对中位数；bootstrap 不计入，没有直接平均单轮百分比。方法见 [分析脚本](</home/zhibin/LakeSoul/.git/upsert-perf/analyze_ab.py#L34-L60>)。

| 比较 | 实际计时口径 | 配对数 | 配对总延迟降幅统计（多对取中位数，单对仅报告该对） | 多对范围 | 证据 |
|---|---|---:|---:|---:|---|
| 本地 A → B | 完整 `execute_upsert` | 3 | 10.974% | 10.699–11.598% | [本地 B 分析](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-529523e53285/analysis.json>) |
| 本地 A → C | 完整 `execute_upsert` | 3 | **24.705%** | **21.326–32.133%** | [本地 C 分析](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-32d6b9b604f6/analysis.json>) |
| 百万行 A → C（仅 1 对，趋势检查） | 完整 `execute_upsert` | 1 | **19.215%** | 单对结果，不作三对范围结论 | [million 分析](</home/zhibin/LakeSoul/.git/upsert-perf/runs/million-eed60696b309/analysis.json>) |
| S3 A → B | 显式 writer/metadata `Tdata` + `Tindex` | 3 | **89.575%** | 89.247–89.755% | [S3 B 分析](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-bf9591a71480/analysis.json>) |
| S3 A → B | 上述流程中的 `Tindex` | 3 | **89.898%** | 89.574–90.069% | [S3 B 索引统计](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-bf9591a71480/analysis.json#L12-L19>) |
| S3 A → C | 显式 writer/metadata `Tdata` + `Tindex` | 3 | **89.796%** | **89.620–89.908%** | [S3 C 分析](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-c3702c20fb04/analysis.json>) |
| S3 A → C | 上述流程中的 `Tindex` | 3 | **90.127%** | **89.943–90.239%** | [S3 C 索引统计](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-c3702c20fb04/analysis.json#L12-L19>) |

B 的本地第 33 轮查询仍约 4.2 QPS，写入优化本身未解决查询退化。C 的正式本地结果如下：每格是三次运行对应统计量的中位数，箭头为 A → C；P95/P99 来自各次实际调用，未合并样本重算总体分位数。

| 第 33 轮模式 | 稳态 QPS | 单次 P95，ms | 单次 P99，ms | checkpoint 首查，ms |
|---|---:|---:|---:|---:|
| index | 4.241 → **19.375** | 241.615 → 56.001 | 276.646 → 59.610 | 320.475 → 350.018 |
| exact | 4.199 → **17.987** | 246.073 → 60.019 | 264.156 → 61.589 | 247.519 → 278.085 |

index 三对 QPS 倍率为 4.3213、4.5689、4.6415，exact 为 4.2556、4.2985、4.2544。首查不是进程冷启动，本组首查有所变慢，不能用稳态收益替代首查结论。正式 C 三对采样 FD 峰值为 A：57,462 / 57,577 / 57,453，C：606 / 614 / 596，见 [C 查询及进程凭据](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-32d6b9b604f6/analysis.json#L225>)。

百万行扩展仅运行 **1 对**，属趋势/规模检查，不是三对结论：1,000,000 行、128 维、4 buckets、`nlist=1024`，33 轮，每轮覆盖 1,000 个 PK，完整 API 总延迟降幅 19.215%。第 33 轮 index QPS 为 1.856 → 2.741，exact 为 1.790 → 3.040；两模式 recall 配对差值均为 0，绝对 recall 为 0.2875，4 次最新表校验全部通过。此处每模式 steady=32、queries=8。首查有模式差异：index 665.926 → 723.558 ms（变慢），exact 563.436 → 550.189 ms（略快）；因此只报告观测到的趋势，不推广为普遍百万行收益。证据见 [million 分析及收据](</home/zhibin/LakeSoul/.git/upsert-perf/runs/million-eed60696b309/analysis.json#L138>)。

S3 最终 C 的第 33 轮稳态结果如下，QPS 仍为三次运行的中位数；**每模式仅 32 次调用**，与上述本地 200 次样本分别报告。该表属于同一显式流水线完成更新后的查询测量。

| 第 33 轮模式 | S3 A QPS 中位数 | S3 C QPS 中位数 | 三对 QPS 倍率 |
|---|---:|---:|---|
| index | 0.896726 | **18.400784** | 20.7903 / 19.9950 / 20.4953 |
| exact | 0.884742 | **16.792272** | 18.8028 / 18.1398 / 18.9927 |

S3 三对采样 FD 峰值分别为 A：13,181 / 14,083 / 14,305，C：1,009 / 1,003 / 984；recall 差值全为 0，12 次最新表校验全部通过，见 [S3 C 查询结果](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-c3702c20fb04/analysis.json#L359>) 与 [S3 C 校验及运行凭据](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-c3702c20fb04/analysis.json#L594>)。

四个已完成比较的 recall 差值均为 0、最新表校验均通过；差值为 0 不代表绝对召回率为 1，本地 C 第 33 轮 recall 随种子为 0.43、0.409、0.3915。第 33 轮 exact provider batch 在 A/C 上仍因覆盖证明约束返回 `NotImplemented`，harness 单独记录 SQL 循环 fallback；没有宣称 native exact batch 成功。入口见 [measure_batch/checkpoint](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L743>)。

## 测量协议

- 固定 100,000 个逻辑 PK，128 维 f32，4 buckets，`nlist=256`、bits=7、`nprobe=16`、top-k=10；每轮覆盖 1,000 个现有键，共 33 轮，`rebuild_mode=auto`。三对种子 42/43/44，同对输入一致、顺序交错，每次试验独立进程、表/root 和 cache 路径。
- 正式研究实际 checkpoint 为 **[0,33]**：末尾 `--checkpoints 33` 覆盖预设，harness 强制加入 0。每个 checkpoint 16 个查询向量；本地每模式稳态 200 次，S3 为资源 guard 缩为 32 次，不能作为同样本量混算。见 [运行器](</home/zhibin/LakeSoul/.git/upsert-perf/run_ab.py#L61-L91>)、[S3 实际参数](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-bf9591a71480/analysis.json#L637-L666>)、[checkpoint 逻辑](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L289-L290>)。
- 8 CPU affinity、8 worker/Rayon 线程；cgroup `MemoryMax=16G`、swap=0；主机无可用 `cpu.max`，没有宣称 CPU quota。L1=512 MiB，L2=1 GiB；jemalloc：`background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000`；`profiling`、AVX2/no-rosegment 构建。内存约每 0.2 秒、FD 约每 1 秒采样，所报峰值为采样值。
- 数据生成、最新 PK oracle、结果解析、EXPLAIN、完整表校验均在计时外；oracle 按键替换向量，更新轮一半查询针对刚覆盖的键。bootstrap 单列，单查询保存 P50/P95/P99 与原始顺序样本，见 [distribution](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L692>)、[verify_latest](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L801>)。
- 本地只计时完整 `table.execute_upsert(batch)`，inline maintenance；S3 分别计时 writer+metadata 与一次显式索引刷新，避免重复维护，不制造 API 阶段拆分。见 [run_execute_case](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L1113>)、[run_case](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.rs#L950>)。

## 根因和实际改动

mutation 后查询进入候选验证 fallback，原路径按 bucket/查询新建 IO session/runtime/store。缓存按 store 的 Arc 分配身份隔离，同一 index/PK locator 内容因此重复落入不同 namespace。磁盘 cache 每个条目持有打开的 File、按字节淘汰；重复的小条目可先耗尽 FD。见 [namespace 规则](</home/zhibin/LakeSoul/rust/lakesoul-io/src/cache/store_namespace.rs#L5-L13>)、[DiskCache](</home/zhibin/LakeSoul/rust/lakesoul-io/src/cache/disk_cache.rs#L191-L241>)。

```text
mutation → 候选验证 → 新 session/store → 新 namespace → 重复 index/PK cache → FD 增长
C：传递原 Arc<TaskContext> → 复用 runtime/store → 保持原 namespace 和缓存命中
```

| 范围 | 源码入口与改动 |
|---|---|
| B：IO 两文件 | [build_incremental](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/builder.rs#L422>) 使用 loaded builder；[extract_vector_batch](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/reader.rs#L51>) 直接提取，覆盖 sliced/list 类型正确性。 |
| B：vector 四文件 | [builder load/insert/flush](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/builder.rs#L241>) 有界读 centroid、跨批 last-wins、消费式 delta flush；[PreparedInsert](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/mod.rs#L3734>) 复用 centroid/量化 scratch、32,000 行子块；[apply_delta](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/mutation.rs#L123>) 线性合并；[write_segment](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/segment.rs#L444>) 避免小对象多余 multipart。 |
| C：reader | [read_configs/read_bucket](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/datasource/file_format/vector_search_exec.rs#L2004>) 使用已有 `from_plain_config_and_context`，传原 `Arc<TaskContext>`，保留 registry/options/runtime/store，不放宽隔离与 fast-path gate。 |
| C：metadata | [IndexCommitView::cluster_stats](</home/zhibin/LakeSoul/rust/lakesoul-metadata/src/index_catalog.rs#L231>) 从已解析视图纯计算；[auto_build_vector_index](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/src/vector_index.rs#L1132-L1151>) 复用该视图，避免额外 resolve，使重建判定绑定同一 generation/version。 |

跨 batch 重复 PK 的原回归为 **14 条 live record，而逻辑应为 12 条**，见 [原始失败](</home/zhibin/LakeSoul/.git/upsert-perf/original-tests.log#L72-L75>)。异常资源路径也有界：[上传调度](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/builder.rs#L94-L110>) 每批最多 8 个、遇错先 drain；[routing capacity](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/mod.rs#L3734-L3764>) 超过 64,000 slots 阈值释放多余空 buffer；[multipart 失败](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/segment.rs#L526-L540>) 显式 abort。这不构成全局内存/FD 硬上限，独立 FD/entry 预算仍需后续处理。

## 验证和限制

通过的针对性测试：105 核心 + 4 upsert（另 2 ignored，见 [vector 日志](</home/zhibin/LakeSoul/.git/upsert-perf/validated-vector-tests.log>)）、16 [IO vector](</home/zhibin/LakeSoul/.git/upsert-perf/validated-io-tests.log>)；C 的 5 [metadata](</home/zhibin/LakeSoul/.git/upsert-perf/reader-metadata-tests.log>)、1 [session adapter](</home/zhibin/LakeSoul/.git/upsert-perf/reader-session-adapter-tests.log>)、1 [实际 updated-table reader 集成](</home/zhibin/LakeSoul/.git/upsert-perf/reader-integration-tests.log>)、2 [store isolation](</home/zhibin/LakeSoul/.git/upsert-perf/reader-isolation-tests.log>)、45 [已有 vector SQL](</home/zhibin/LakeSoul/.git/upsert-perf/reader-vector-sql-tests.log>)。新增 reader 集成在原实现上失败于 `index must reuse cached locator entries`，见 [原始 reader 回归](</home/zhibin/LakeSoul/.git/upsert-perf/original-reader-regression.log#L27-L37>)。

规模/批量 guards 使用 C binary 单独运行，不是 A/B 性能比较；收据目录名中的 `A` 是运行器单 binary 标签，不是原始 baseline。每次查询仅 8 次稳态调用，检查对应 checkpoint 查询质量、完整最新表及进程退出状态。

| C-only guard | 实际配置 | 最新表/查询检查、退出 | 采样 FD 峰值 | 收据与结果 |
|---|---|---|---:|---|
| wide vector | 100k × 768d，batch=1,000，4 buckets，10 rounds；checkpoint [0,10] | round 0/10 最新表校验通过、查询质量通过、exit 0 | 922 | [receipt](</home/zhibin/LakeSoul/.git/upsert-perf/runs/wide-b156558d003a/pair-1-A/receipt.json>) · [JSONL](</home/zhibin/LakeSoul/.git/upsert-perf/runs/wide-b156558d003a/pair-1-A/results.jsonl>) |
| small batch | 100k × 128d，batch=100，4 buckets，3 rounds；checkpoint [0,3] | round 0/3 最新表校验通过、查询质量通过、exit 0 | 257 | [receipt](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-f6f60129bb72/pair-1-A/receipt.json>) · [JSONL](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-f6f60129bb72/pair-1-A/results.jsonl>) |
| large batch | 100k × 128d，batch=10,000，1 bucket，3 rounds；checkpoint [0,3] | round 0/3 最新表校验通过、查询质量通过、exit 0 | 178 | [receipt](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-3f3b06c9f76c/pair-1-A/receipt.json>) · [JSONL](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-3f3b06c9f76c/pair-1-A/results.jsonl>) |

这些 guard 只支持“该 C 构建在所列配置下完成并通过记录的 correctness 检查，采样到相应 FD 峰值”；它们不支持 batch、维度或吞吐的 A/B 增益结论。exact batch 在含 mutation 的 checkpoint 仍可能因覆盖证明未实现而返回 NotImplemented，脚本记录的 serial SQL-loop fallback 成功不等同于 native exact batch 被验证。

另有 C 的 **FD/正确性诊断**：checkpoint [0,1,10,32,33] 均执行 200 次稳态查询并完成，采样 FD 峰值 1,196，最新行校验通过，见 [诊断凭据](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-3aa2cfab33d7/pair-1-A/receipt.json>)、[诊断 JSONL](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-3aa2cfab33d7/pair-1-A/results.jsonl>)。原始完整流程在 `RLIMIT_NOFILE=65535` 下发生 [EMFILE](</home/zhibin/LakeSoul/.git/upsert-perf/runs/screen-ccc1ffb68891/pair-1-A/process.log#L374>)。C 诊断时有并发 QA，**其延迟不用于正式 A/B**；本地 C 性能数据来自独立三对研究。

原始 strict Clippy 因四项既有 lint 失败，见 [基线 Clippy](</home/zhibin/LakeSoul/.git/upsert-perf/baseline-clippy.log#L107>)；C metadata/DataFusion 普通 warning 模式 Clippy 退出 0，未新增 production warning，见 [C Clippy](</home/zhibin/LakeSoul/.git/upsert-perf/reader-clippy.log>)。测量用 benchmark 曾有一条 cosmetic `collapsible_if` warning；最终源码只将不计时的 S3 CLI 配置嵌套 `if` 改写为等价 let-chain，不改变输入、计时、指标或 production。原样 measured harness 已归档为 [measured-vector-upsert-bench.rs](</home/zhibin/LakeSoul/.git/upsert-perf/measured-vector-upsert-bench.rs>)，SHA-256 `318177284cfea9930dbf66318c2c757046adda61b69f295613a5a45c8c7f61fd`；清理范围见 [harness-style-cleanup.json](</home/zhibin/LakeSoul/.git/upsert-perf/harness-style-cleanup.json>)。样式整理后的 benchmark 目标已通过 `clippy -D warnings` 和 `test-fast --help` 编译/启动检查，见 [最终 benchmark Clippy](</home/zhibin/LakeSoul/.git/upsert-perf/final-harness-clippy.log>)、[帮助与编译检查](</home/zhibin/LakeSoul/.git/upsert-perf/final-harness-help.log>)；这不表示整个工作区的严格告警检查通过。

所有性能实验表的数据文件均为 Vortex（store 隔离单元测试另覆盖 Parquet 兼容性）；GC 关闭，33 轮定时窗口故意不做 compaction，以观察覆盖写与 mutation/segment 累积。另行小表 compaction 已验证真实 CompactionCommit/Vortex 输出，随后停止 listener；JNI/class 构建来源未知，只作功能 smoke，不作性能或所有测量表已 compact 的证明，见 [compaction 凭据](</home/zhibin/LakeSoul/.git/upsert-perf/tools/compaction-smoke-proof.json>)。

S3 原始 Rust `execute_upsert` 在数据提交后因 inline 维护缺少 `fs.s3a.bucket` 报错，留下 active data file、未重试，见 [S3 API 失败凭据](</home/zhibin/LakeSoul/.git/upsert-perf/runs/smoke-ff61dba40de4/pair-1-A/process.log#L6>)。S3 B/C 数字只代表显式 writer/options + index 流水线，不能称为完整 Rust API 或 Python wrapper 端到端时间。本报告未测量应用层 RMW、SQL `ON CONFLICT` 或 Python wrapper 的耗时。

规模队列已完成并纳入报告：百万行结果仅为单对趋势，wide/small/large batch 为 C-only correctness/FD guards；上述低样本 guard 均不作性能增益结论。当前没有待补实验结果。

## 复现与产物

基准的构建、参数和计时边界见 [使用说明](</home/zhibin/LakeSoul/rust/lakesoul-datafusion/benches/vector_upsert_bench.md>)。本机的逐次延迟、JSONL、分析、二进制/源码指纹和回归失败证据保存在 `.git/upsert-perf`，属于本地研究产物，不随 Git 源码自动分发。两份基线/候选的 production 使用相同 profiling 配置和测量 harness。

测量结束后，仅删除了已成功退出实验的可再生私有缓存目录，原始数据、索引、结果、失败证据和指纹保留，见 [缓存清理记录](</home/zhibin/LakeSoul/.git/upsert-perf/cache-cleanup.json>)。所有临时 compaction listener 已停止；未停止预先存在的 PostgreSQL 或对象存储服务。代码修改留在 `refine_upsert`，未创建提交或推送。
