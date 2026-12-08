# 向量查询多段重排的单 lane 解包

查询进程加载向量分片时，段边界可能落在一个 FastScan 批次中间。多段重排按原顺序从输入段提取每行的量化码，再由现有打包器写回对齐的批次。这里复用向量合并已验证的单 lane 解包，每次只提取目标行。原始分数因子、键、段版本、出生版本、尾部填充和输出打包均沿用同一段组装代码。入口覆盖 eager 和 lazy 共用的错位重排。单段和对齐拼接按原有分支执行。 [重排实现](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/ivf/cluster.rs:603>)

## 固定切面

每个维度使用一个已完成原始 compaction 的本地 Vortex 固定切面。两个分支在同一个基准二进制里交替执行，每侧启动四次全新的进程。每进程执行一次首次查询和八次缓存命中查询，结束时重新核对 Native 文件、当前索引提交和向量值。另起进程通过 `strace` 统计文件系统实际返回的读取字节。 [固定和持续写入对照数据](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/comparison.json>)

| 固定切面 | 首查收集中位时延 | 段读取与组装中位耗时 | 首查向量读回字节每侧 | Recall@10 |
|---|---:|---:|---:|---:|
| 64 维，65,536 行 | 60.61 → 55.84 ms | 38.71 → 34.49 ms | 10,136,398 | 95.56% |
| 768 维，8,192 行 | 41.04 → 33.36 ms | 21.84 → 13.54 ms | 11,113,815 | 93.33% |

同一切面的两个分支读回的段和 mutation 字节逐项相等，后续八次查询的向量读回量为零。两个维度的缓存命中查询中位时延分别为 4.05 → 3.95 ms 和 5.52 → 5.62 ms。768 维固定切面的召回低于 95% 的持续写入验收门槛，其结果用于同一输入的加载与组装比较。 [64 维读取明细](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/fixed-64d/on-trace/held-eager-trace/read-summary.json>) · [768 维读取明细](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/fixed-768d/on-trace/held-eager-trace/read-summary.json>)

## 持续 upsert

每侧使用新建的隔离库，基数为 65,536 行、64 维、四个 IVF cluster，查询 `nprobe=4`。从包含 28 批变更的相同切面继续写入 48 批，每批 1,170 行，向量值实际变化。四组均为约 1,193.4 行/s、96 次查询和 47 次实际写入重叠。两条路径用相同维护进程及参数，Recall@10 为 97.29%–97.40%。终态核对 77 个有序 Native 活跃文件、完全一致的向量值指纹和索引源证明。 [回放结果](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/comparison.json>)

| 指标，原路径 → 单 lane | 第一对 | 反向顺序第二对 |
|---|---:|---:|
| 收集 QPS | 23.78 → 26.25 | 24.48 → 25.62 |
| 收集 P95 / P99 | 72.98 / 92.37 → 65.03 / 67.80 ms | 70.89 / 85.87 → 67.67 / 71.13 ms |
| 查询内段读取和组装累计耗时 | 1,949.54 → 1,680.43 ms | 1,939.15 → 1,691.96 ms |
| Native 写入累计服务耗时 | 414.44 → 416.41 ms | 407.94 → 409.36 ms |
| catchup 累计服务耗时 | 1,540.05 → 1,523.79 ms | 1,536.92 → 1,517.63 ms |
| consolidation 累计服务耗时 | 801.38 → 793.42 ms | 799.74 → 802.18 ms |
| Native 提交至索引覆盖 P95 / P99 | 1,138 / 2,270 → 1,178 / 2,117 ms | 1,159 / 1,226 → 1,158 / 2,159 ms |
| 最后一次写入至排空 | 2,032 → 2,027 ms | 2,055 → 2,035 ms |
| 向量发布 | 60 → 60 | 61 → 59 |
| consolidation 编码读取 / 写出 | 34.28 / 30.38 → 34.05 / 30.18 MB | 33.96 / 30.15 → 34.40 / 30.43 MB |
| 向量存储增长 | 38.32 → 38.13 MB | 37.95 → 38.38 MB |
| 查询与写入进程组采样内存峰值 | 313.86 → 297.36 MiB | 293.89 → 300.30 MiB |
| 维护进程组采样内存峰值 | 77.96 → 80.55 MiB | 81.27 → 81.53 MiB |

每侧原始数据均增长 48 个 Vortex 文件和 12,579,960 B。收集 QPS 由 SQL collect 调用耗时计算，各侧实际接收查询约 2.035 次/s。另四组追踪样本的向量段与 mutation 文件正向读取返回量分别为 529.94 → 528.43 MB、542.55 → 530.47 MB，对应 eager 装载次数 44 → 44、45 → 44。表里的时延取自无追踪回放。读取归因依据精确的查询日志窗口和历史段文件清单，Vortex 读回量单列，其中也包含并发写入者的读取。 [并发读取归因](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/live-read-comparison.json>)

最终路径直接调用共用解包函数。10 项向量回归通过，包含空锚点、错位段、编码合并和六种维度下全部 32 个 lane 的逐位校验。 [回归日志](</home/zhibin/LakeSoul/.git/vector-maintenance/round38-lane-repack-JzbUdMla/retained-qa.log>)

## 预热准入验证

独立的本地文件原型使用同一个打开的文件句柄核对对象长度，通过 CRC 与完整布局扫描进行解码准入，并在异步等待取消后仍对后台读取持有预算。12 个历史分片的 3,105 段和 176 个 mutation 对象通过校验，204 组整分片和 prepared 查询的返回键、版本和分数位值与现有读取路径一致。多段组装的 Rust 申请量最高约 19.63 MiB，内部持有者释放后预算归零。上线预热还需验证当前 CID 与已加载对象的绑定、生产缓存竞态以及所有持有者的预算。 [准入复核](</home/zhibin/LakeSoul/.git/vector-maintenance/round37-eager-admission-vRfSVWaA/verification.json>)
