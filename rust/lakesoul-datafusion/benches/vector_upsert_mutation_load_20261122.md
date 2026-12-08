# 持续 upsert 下的 eager 向量查询 mutation 装载

向量查询首次装载分片时，读取当前索引提交关联的 mutation 链，再按键和出生版本判断物理记录是否有效。新的 eager 入口从已校验的对象字节直接构造键，把各条严格有序的记录归并为一张有序键表。同一个键由离链头最近的记录决定，即使该记录写入的 revision 数值较小。旧格式中无序或重复的键仍交给原来的树表归并。 [mutation 入口](</home/zhibin/LakeSoul/rust/lakesoul-vector/src/rabitq/mutation.rs:329>) · [eager 调用点](</home/zhibin/LakeSoul/rust/lakesoul-io/src/vector/search.rs:407>)

## 持续写入对照

两个方向各使用一对独立的本地 Vortex 数据库。每组从同样的已压实基表和 28 批实际变更继续写入 48 批，每批 1,170 行。基表有 65,536 行、64 维和 4 个 IVF cluster，查询使用 `nprobe=4`。各组写入约 1,193.4 行/s，提交 96 次查询，发生 47 次写入与查询重叠。查询开关在同一份二进制内切换，两个分支的维护进程使用相同的 mutation 实现。Recall@10 为 97.29%–97.40%。 [查询对照数据](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/query-only-comparison.json>)

| 指标 | 第一对，原路径 → 优化 | 第二对，原路径 → 优化 |
|---|---:|---:|
| 平均每次 mutation 装载 | 8.36 → 2.93 ms | 8.51 → 2.96 ms |
| 收集 QPS | 25.61 → 26.89 | 25.07 → 26.94 |
| 收集 P95 / P99 | 65.17 / 72.83 → 59.21 / 73.04 ms | 67.21 / 83.89 → 60.19 / 79.01 ms |
| Native 写入累计服务耗时 | 426.75 → 423.67 ms | 431.61 → 410.59 ms |
| 向量 catchup 累计服务耗时 | 1,533.53 → 1,571.98 ms | 1,562.24 → 1,538.98 ms |
| 向量 consolidation 累计服务耗时 | 798.32 → 798.04 ms | 812.37 → 809.43 ms |
| Native 提交至索引覆盖 P95 / P99 | 1,142 / 2,122 → 1,197 / 1,226 ms | 1,249 / 2,253 → 1,262 / 2,264 ms |
| 最后一次写入至观测到排空 | 2,164 → 2,186 ms | 2,068 → 2,224 ms |
| 向量索引发布次数 | 60 → 61 | 59 → 59 |
| consolidation 编码读入 / 写出 | 34.38 / 30.38 → 33.97 / 30.16 MB | 34.47 / 30.49 → 34.47 / 30.49 MB |
| 向量索引存储增长 | 38.32 → 37.96 MB | 38.57 → 38.43 MB |
| 查询和写入进程组采样内存峰值 | 294.90 → 304.49 MiB | 333.28 → 325.81 MiB |
| 向量维护进程组采样内存峰值 | 80.17 → 79.54 MiB | 83.37 → 79.34 MiB |

收集 QPS 按 SQL collect 的累计耗时计算。每组实际接收约 2.035 次查询/s。各组终态都覆盖源版本 78，核对了原始向量值指纹和 77 个有序活跃文件。各组增加 48 个 Native Vortex 文件和 12,579,960 B。覆盖时间取自轮询首次看到覆盖提交的时间，每组覆盖 P99 对应 48 次写入中的最大值。 [查询和维护收据](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/query-only-comparison.json>)

额外四组启用本地读取追踪，按查询日志时间窗口累计向量文件的实际读取返回量。两对分别是 530.47 → 541.82 MB 和 542.55 → 529.94 MB，eager 装载次数分别是 44 → 45 和 45 → 44。表中的时延来自未启用追踪的回放。 [并发读量](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/query-only-read-comparison.json>)

## 固定切面与兼容性

| 固定切面 | mutation 装载中位数 | 首查 collect 中位数 | 向量读取每侧 | Recall@10 |
|---|---:|---:|---:|---:|
| 64 维，65,536 行 | 6.33 → 3.00 ms | 57.50 → 55.21 ms | 10,136,398 B | 95.56% |
| 768 维，8,192 行 | 2.71 → 1.55 ms | 33.63 → 32.84 ms | 11,113,815 B | 93.33% |

每个切面每侧启动四次独立进程。两条路径读取相同的段与 mutation 字节。768 维切面的召回低于持续写入验收线，测量用于比较同一切面的装载成本。12 个历史分片的有序键和 revision 逐项相等。在包含 28 条记录、26,881 个不同键的 64 维链中，内存对象存储上的解码与归并中位耗时约为 4.57 → 1.34–1.36 ms。该链的最大同时申请量从 2.63 MB 降至 2.36 MB，结果向量容量对应的申请内存从 0.86 MB 增至 1.05 MB。部分较小链的申请峰值也有上升。24 组兼容性样例覆盖多种键长度、空 delta、旧格式重复键和非单调 revision。15 项向量回归覆盖 mutation 错误、编码合并和段边界。 [固定切面](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/comparison.json>) · [申请量与兼容性数据](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/micro-verification.json>) · [回归日志](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/retained-qa.log>)

查询与维护同时试用时，两对回放的索引覆盖 P99 从 1,211 增至 2,173 ms、从 2,184 增至 2,284 ms。保留的改动只接入 eager 查询入口，收益范围是 mutation 装载与查询收集时间。八组联合及查询端定时回放和四组查询端追踪均使用各自新建的数据库。 [联合回放覆盖分析](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/joint-coverage.json>)

八组定时回放的 384 次写入中，有 10 次索引覆盖超过 1.8 秒。这些写入的持久入队时间在客户端记录提交后 908–974 ms，覆盖它们的索引提交记录在入队后 1,102–1,184 ms 生成，源版本比对应写入高 2。覆盖时延取自维护水位轮询，索引提交记录的创建时间可能早于事务可见时间。 [入队与覆盖时间](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/catchup-wait.json>)

最终构建在隔离的 64 维固定切面完成 9 次索引查询，召回序列与候选分支一致。首次查询加载一次 mutation 链，后 8 次从缓存命中。 [最终入口复核](</home/zhibin/LakeSoul/.git/vector-maintenance/round42-mutation-merge-LTqoFj6t/retained-entry-verification.json>)

## 本轮撤回的多段重排候选

直接提取打包的行并移动键和版本数组，在固定切面的 77 个多段重排样本上保持逐字节一致。64 维示例的独立重排耗时从 6.10 降至 3.62 ms。持续写入的两对样本中，查询收集 P99 分别从 94.35 升到 97.96 ms、从 76.10 升到 89.27 ms，排空分别增加 108 ms 和 128 ms。试验已撤回，现有单 lane 实现的源码哈希已复核。 [重排对照](</home/zhibin/LakeSoul/.git/vector-maintenance/round40-repack-cost-h6Ii4WvJ/comparison.json>) · [撤回复核](</home/zhibin/LakeSoul/.git/vector-maintenance/round40-repack-cost-h6Ii4WvJ/verification.json>)
