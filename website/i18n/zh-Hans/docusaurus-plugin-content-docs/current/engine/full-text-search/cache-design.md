---
sidebar_position: 4.5
sidebar_label: 缓存设计
---

# 全文检索缓存设计

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

本页说明 LakeSoul 共享全文检索缓存的设计，是[架构与缓存](architecture.md)中缓存摘要背后的设计依据；运维参数见[配置](configuration.md)，完整实测表格见[性能基准](benchmarks.md)。本文面向修改缓存路径的开发者，以及需要为缓存做容量规划或排查问题的运维人员。

> **Phase 1 范围说明。** §1–§8 描述最初的 per-shard 缓存架构。Phase 1（2026-12-30）增加了多 split 构建、shard **view** 加 per-split L1 entry，以及确定性 P/S/U 放置，并把相关机制改为 per-split：2Q 准入与填充、半预算资格、硬上限记账和填充后的 invalidate。下文中若仍有 shard 级措辞，以[§9.3](#93-缓存粒度与后续方向)的 per-split 规则为准。**Phase 1.5（2026-12-31）增加读时 shard 合成：** 多 split shard 始终在读取时合成为一个 shard 级 Tantivy `Index`/`Searcher`，split entry 只保留不可变 `SplitBundle`，shard view 仅在保守 L1 准入检查通过时为 Full 放置缓存一个 composed reader。§9.3 的 per-split 规则与 Phase 1.5 说明共同描述当前行为；其中保留的较早 Phase 1 实测均标注为读时合成前的历史值。composed-reader 缓存需通过保守 L1 记账准入（含已加载 mutation 链的估算堆占用与双计共享 payload）；未准入时 Full 放置保留 cached split entry，但使用 transient composed reader。对 mutation-backed shard，在 shard view L1 miss 时，先用同一懒读租约加载 mutation 链，再以实际加载表的 `estimated_heap_bytes()` 做 L1 放置规划；warm view L1 hit 跳过规划与 mutation 侧车读取（split 也命中 L1 时不取租约）。同一 view snapshot 上，保留 composed reader 时并发冷 composed 构建共享一个 reader；未保留时每查询构建 transient reader。

## 1. 目标与不变量

文本查询从对象存储读取不可变的 `.split` 对象，并为每个 split 打开 prepared Tantivy 索引。缓存用于消除重复的读取与打开；它绝不能改变查询返回的内容。

**目标**

- vector-only 查询行为不退化，冷 text 查询或扫描不会按固定优先级挤掉 vector 热 entry；
- 热 text 查询命中 L1；重启后的进程或同机其他进程复用 L2；
- 冷 miss 只支付一次整对象读取；L2 命中不会把 split 解包成本地目录；
- text、vector 与主键 locator 共用现有索引缓存与预算，不需要新增容量配置项。

**不变量**

- **对象存储是唯一事实来源。** L1 与 L2 只缓存由 `.split` 派生的不可变数据；任何缓存 entry 或缓存文件都可以丢弃并从对象存储重建。
- **缓存不参与正确性判断。** 覆盖证明、mutation 链、CDC 可见性、snapshot、精确校验和读租约仍由查询路径检查；缓存的 prepared reader 和统计量只是更快地算出同样的候选与分数。
- **commit 准入有序。** 只有不旧于当前缓存 entry 的 commit 才能替换它；旧 commit 查询绕过缓存；invalidate 会等待 in-flight load，避免 loader 把已失效 entry 复活。
- **L2 文件绑定完整 key。** 完整缓存 key 写入文件 header；路径 hash 碰撞或他人 key 的遗留文件按 miss 处理且绝不被删除；只有结构损坏或打开阶段校验失败才会 invalidate。
- **L1 对单 entry 有硬上限。** `memory_bytes()` 超过 L1 预算的 entry 只服务当前查询、不会插入，因此不会挤掉已驻留 entry 或让名义预算失真；既放不进 L1 也没有 split 能进入 L2 半预算的 shard，直接走与 cache-off 相同的 loader。
- **不做查询结果缓存、不做跨进程 L1、不做分布式缓存。**
- **只有一套实现。** text、vector 与主键 locator 共用同一个 L1 池和同一个 L2 组件；没有 text 专属缓存目录、进程或淘汰框架。

**为什么用一个共享池，而不是 per-kind 配额**

Linux page cache、Moka/Caffeine 风格缓存和单池 KV 缓存都用一个容量加频率感知准入，而不是固定切片；静态切片在某一类空闲时会浪费容量，还增加配置。因此 LakeSoul 不新增 text 专属容量变量。QPS 保护来自另外四件事：L1 按真实私有堆记账、按频率准入（L1 用 Moka TinyLFU，L2 用 2Q）、text 的异步资源消耗有上限，以及一条明确的规则——当 vector 与 text 的热集之和超过共享预算时，使用现有容量变量扩容，或在部署上拆进程/拆实例。硬隔离靠进程边界实现，而不是缓存配额。

## 2. 分层架构

```text
L3  对象存储 —— 唯一事实来源
      {table}/_text_index/{column}/{partition}/{bucket}/{split_id}.split
        │  L2 未命中：一次整对象 GET；进入 L1/2Q 前校验 size、header/footer、
        │  num_docs 与每文件 CRC32
        ▼
L2  本地磁盘 —— 一个共享 IndexDiskCache（同一根目录、预算与 LRU）
      <LAKESOUL_CACHE_PATH>/index-cache/
        ├─ segments/   vector segment
        ├─ pk/         主键 locator 索引
        └─ text/       text split 缓存文件（namespace 名称，不是配额）
      一个 split = 一个带 key 绑定的缓存文件：
        LSXC header（magic、version、key_len、payload_len、key）+ LSTX payload
      共享 LAKESOUL_INDEX_SSD_BYTES 预算；全局字节 LRU；L1 级 2Q
      临时文件 + fsync + 原子 rename；跨进程锁 <hash>.lock.tmp
        │  L2 命中：校验 header、key、payload 长度、文件长度与 num_docs；
        │  ≤1 MiB payload 堆读并校验 CRC；>1 MiB mmap；不解包
        ▼
L1  进程内存 —— 一个共享 Moka resident cache（TinyLFU + LRU）
      ├─ text 与 vector shard entry 共用同一个自适应字节预算
      ├─ text entry 按私有堆计费：prepared reader 估算、heap payload、
      │  mutation 链、128 KiB 统计缓存预留
      ├─ resolved commit view 按查询解析并在查询内复用；混合查询的
      │  RetrievalSnapshot 边界已预留但尚未接入查询计划
      └─ 租约：SQL、ES 网关与 Python/Daft 传入 IndexLeaseProvider；
         loader 只在 L1 miss 时按精确 resolved commit 取读租约
```

- **L3 —— 对象存储。** 保存每个 `.split` 的唯一权威副本。冷 miss 时一个 split 需要一次整对象 GET；L2 命中不读取 L3。
- **L2 —— 共享 `IndexDiskCache`。** `segments`、`pk` 和 `text` 共用同一根目录、同一 `LAKESOUL_INDEX_SSD_BYTES` 字节预算和同一个 LRU。`text` 是分类与目录布局用的 namespace 名称，不是容量配额。
- **L1 —— 共享 Moka 缓存。** text shard entry 与 vector shard entry 在同一个自适应字节池中按 Moka 的 TinyLFU 准入和 LRU 淘汰竞争。一个 text shard entry 由 view 加 per-split entry 组成：单 split entry 保存 prepared reader，多 split entry 只保存不可变 `SplitBundle`；view 保存 mutation 链、birth version、统计缓存、待填充的 L2 pending，以及（Full 放置且准入通过时）一个 composed reader（§9.3）。
- **这里不缓存的内容。** 共享缓存不保存查询结果和租约。resolved commit view 在查询内复用（catalog 另有按 commit 复用的 view cache）；混合查询的 `RetrievalSnapshot` 是预留边界（见 §10）。
- **绕过数据页缓存。** `_text_index` 对象绕过数据页的 `ReadThroughCache`，因此 split 不会在共享索引缓存之外又被复制进数据页缓存层。

**缓存访问路径**

- **L1 命中。** 查询解析出 commit 后，缓存返回该精确 commit 的 entry；不取租约，也不访问对象存储或本地文件。对 mutation-backed shard，warm view L1 hit 还会跳过放置规划与 mutation 侧车读取。
- **L1 miss、L2 命中。** loader 先为精确 resolved commit 取读租约，校验带 key 绑定的缓存文件，打开只读 `SplitBundle`（映射或堆读 payload），再把 entry 插入 L1。不读取 L3 split；在 view L1 miss 时，mutation-backed shard 会在同一租约下先加载 mutation 链，使规划器预留实际加载表的 `estimated_heap_bytes()`。
- **L1 miss、L2 miss。** loader 取读租约，从 L3 为每个缺失的 split 各下载一次，校验后直接用内存 bundle 回答查询。该 split 成为待填充的 2Q pending；只有同一 shard 的第二次逻辑 search 访问才异步写 L2（严格 2Q）。
- **旧 commit。** 查询解析到的 commit 旧于缓存中的 entry 时，绕过缓存执行自己的 loader；不写入、不驱逐、不替换新的 entry。
- **不可缓存 shard。** 若没有任何 split 能进入 L2 半预算，且 shard 的最小堆占用（`sum(split.file_size)`）已超过 L1，text loader 会跳过共享缓存查找/插入与 2Q 准入，直接执行与 cache-off 相同的 loader；各 split 也在 split 层跳过 L2 lookup（不打开/校验 L2 文件，不记 L2 miss）。租约语义不变（§4.2、§5.2）。

## 3. Store scope 与缓存 key

store scope 抽象是 `StoreCacheNamespace`（`lakesoul-io/src/cache/store_namespace.rs`），它提供两个身份：

- **`token()`** —— 进程内身份，只用于 L1 key。它由 process nonce 与 store id 组成，因此 entry 不跨进程，也不会在指针复用后误命中。带 scope 的缓存 entry 持有 namespace 的 `Arc`（进而持有 store），在 entry 存活期间保持该分配不被复用。
- **`disk_identity()`** —— 用于 L2 key 的跨进程身份。已知 backend 为 `v1|<backend identity>`；opaque store 为 `v1|mem:<token>`，包含 process nonce，因此不会跨进程复用。

已知 backend 身份由生效的后端配置（解析后的 endpoint、bucket、root）派生，不含凭据：

- 在 store 注册时显式登记的身份（`LakeSoulS3Store`、HDFS，以及 S3 的 read-through 包装层）；
- 从 store 的 Display 形式读取的 `LakeSoulS3Store<<identity>>` backend 身份；
- 剥离 LakeSoul 包装层（如 `MonitoredObjectStore`、`SchemaInferenceStore`）后的规范化 `LocalFileSystem` root。

缓存 key 不再直接 hash store 的 `Display`/`Debug` 字符串。opaque 或无法识别的 store 保留分配身份：不同的 opaque store 相互隔离，代价是无法跨进程复用。

**Key**

- L1 text shard：`(Text, token(), normalized index prefix)`，末尾 `/` 会被 trim；entry 同时记录解析时的 `commit_id`。
- L1 vector shard：`(Vector, token(), normalized index prefix)`。
- L2 text split：`disk_identity + '\0' + full object path`，对象路径为 `prefix_without_slash + '/' + split_filename`，例如 `_text_index/.../<split_id>.split`。split id 是 UUID，新 commit 会生成新 split，因此 key 中既没有 commit id，也没有可变元数据。

**路径 hash 与 keyed 容器**

`IndexDiskCache::path_for("text", key, "split")` 对完整 key 做 64-bit FNV-1a，在共享缓存根目录下生成 `text/<hash>.split`。hash 只用于定位文件，完整 key 保存在文件 header 中：

```text
LSXC 容器（20 字节固定头 + key + payload）
  magic "LSXC" (4) | version (4) | key_len (4) | payload_len (8) | key | LSTX payload
```

打开时校验 header 的 magic、version、key 长度、payload 长度与文件总长度。由于 header 绑定了完整 key，hash 碰撞或他人 key 的遗留文件都无法被当作当前 split 打开。失败分类彼此区分：

- `CacheKeyMismatch` —— 文件结构合法但属于其他 key；按 miss 处理，文件保留原处。
- I/O `NotFound` —— 没有缓存文件；按 miss 处理。
- header 非法、版本不符、长度不符、payload 截断，或 footer/区间/`meta.json` 校验失败 —— 当前 key 的结构损坏；invalidate 该文件并从 L3 重新获取。
- 其他 I/O 失败 —— 回退 L3，不删除文件。

生产 L2 打开路径还会把 `num_docs` 与 catalog 项比较，并要求 header 的 `payload_len` 等于 catalog 的 `split.file_size`，因此同 key、header 合法但内容陈旧的缓存文件会被拒绝。

**Key 与失效矩阵**

| 缓存对象 | Key | 复用条件 | 失效与淘汰 |
|---|---|---|---|
| L1 text shard | `(Text, token(), normalized prefix)` + entry `commit_id` | 同一 commit 且 entry `memory_bytes()` ≤ L1 预算（超过预算的 entry 只服务当前查询、不插入）；同 commit 并发 miss 只加载一次，等待者复用 entry；不同 commit 不 join | 只有更新的 commit 可替换；旧 commit 查询绕过缓存；`invalidate`/`invalidate_scoped_commit` 等待 in-flight load；TinyLFU 准入 + LRU 淘汰；索引 drop 时按 prefix invalidate；单 entry 超过 L1 预算不插入 |
| L1 vector shard | `(Vector, token(), normalized prefix)` | 现有 vector 语义；单 entry 超过 L1 预算不插入 | 共享 Moka 预算；与 text 按频率公平竞争 |
| L1 BM25 统计 | shard snapshot 内排序去重后的查询词项（或单个词项） | 同一 shard snapshot 与 commit | 有界 Moka 缓存（64 / 64 / 256 / 1 项）；超过 32 个词项不缓存；错误不缓存；随 L1 entry 失效 |
| L2 text split | `disk_identity + '\0' + prefix/filename`；文件为 `text/<FNV-1a>.split` | 缓存已启用且文件长度 ≤ 共享 L2 预算一半；keyed header、长度与 `num_docs` 校验通过；CRC 规则见 §6 | 共享字节 LRU；损坏或打开失败时 invalidate 并回退 L3；超过一半上限的文件不被 lookup/serve，且留在原处；key 不匹配、I/O `NotFound` 与其他 I/O 错误不删除；跨进程填充锁 |
| L2 vector segment / PK locator | 现有 key | 现有 vector/PK 语义 | 共享字节 LRU；不设 per-kind 配额 |

若 shard 既不满足 L1 准入（`sum(split.file_size)` 超过 L1 预算），也没有任何 split
满足 L2 半预算资格，则不会走上述矩阵：text loader 直接调用与 cache-off 相同的
loader（§5.2）。

## 4. L1：共享进程内 shard 缓存

L1 是 `lakesoul-io/src/index/cache.rs` 中的进程级 Moka 缓存。entry 经过类型擦除，因此 text 与 vector 共享同一字节预算、同一 TinyLFU 准入和同一 LRU。text shard value 由 view（split 描述、放置、mutation 链、birth version、统计缓存与待填充的 L2 pending）加 per-split entry 组成：单 split entry 保存其 prepared text index，多 split entry 只保存不可变 `SplitBundle`，view 在 Full 放置且通过保守 L1 准入检查时可缓存一个 composed shard 级 reader（§9.3）。

### 4.1 commit 准入与并发

- shard load 不再使用 Moka `try_get_with`。同一个 key 的 loader 由 64 个分片 async lock 之一串行化，全局 invalidate `RwLock` 负责排序 load 与 invalidate；loader 先取 invalidate 读锁，再取 per-key load 锁。
- 同一 key、同一 commit：只运行一个 loader，并发等待者在锁内重新检查并复用已插入的 entry（计为命中）。
- 更新 commit：加载完成后直接 insert，替换旧 entry。
- 旧 commit：锁内重新检查后绕过缓存，执行自己的 loader；结果返回给本查询，但不写入、不驱逐、不替换新 entry。
- 不同 commit 不会 join 同一个 loader；loader 错误只属于触发它的查询，不会传播给其他 commit 的等待者。
- `invalidate` 和 `invalidate_scoped_commit` 取写锁，因此会等待 in-flight loader 完成并 insert 后再删除 entry；invalidate 之前开始的 load 无法复活 entry。scoped 变体只在当前 entry 仍等于目标 commit 时删除，因此旧 commit 的 L2 fill 不会误删新 entry；它还会统一 prefix 末尾的 `/`。
- key 构造与 invalidate 对末尾 `/` 做一致归一化，调用方带不带 `/` 都指向同一个 shard。

### 4.2 堆内存记账

- L1 只按进程私有堆计费，不按 split 文件大小计费；文件大小属于 L2 字节预算和 OS page cache。
- `CachedTextShard::heap_bytes` 是私有字段（没有公开的 `bytes` 字段），其值为：
  - 每个 split 的 prepared-reader 估算：`size_of::<PreparedTextIndex>()` + 4 KiB base + 每 segment 1 KiB；
  - `SplitBundle::heap_payload_bytes()` 给出的堆上 payload 字节：L3 内存 bundle、L2 命中的 ≤1 MiB 堆读，以及大文件 mmap 超限/失败后的堆读回退，都按实际 payload 字节计入；L2 命中且 mmap 成功时报告 0；
  - 已加载 mutation 链的 `estimated_heap_bytes()`；
  - 每 shard 为有界统计缓存固定预留的 128 KiB。
- 多 split Full 放置的 composed-reader 缓存需通过准入检查。对 mutation-backed shard，在 shard view L1 miss 时，`open_cached_shard_with` 先用同一懒读租约加载 mutation 链并预加载到 view loader（mutation 表可能远大于其记录数），再把实际加载表的 `estimated_heap_bytes()` 传入规划器；规划器预留同一估算堆——view 权重仍计 `estimated_heap_bytes()`——并要求 L1 同时容纳 view 基础、该 mutation 堆、composed reader 估算、全部 split entry 固定估算，以及 L1 split 与 ≤1 MiB L2 split 的计费 payload 双份（view + split entry）。warm view L1 hit 跳过规划与 mutation 侧车读取；split entry 也命中 L1 时不取租约。若该保守总量放不进 L1，放置仍为 Full、split entry 继续缓存，但每个查询构建 transient composed reader。双计是刻意的保守策略，不会少记内存，但 L1 预算紧张时可能禁用 composed-reader 缓存。
- mmap 文件页是可回收的 OS page cache。若再按 split 大小计一份账，text entry 会在文件页本可回收时显得很大，并让 vector entry 无谓地被淘汰。
- 某个 split 的 2Q 填充成功后，只丢弃该 split 的 heap-backed L1 entry；下一次查询从 L2 重新打开该 split。此时大文件映射 payload 只计 prepared-reader 估算，而堆读 payload（≤1 MiB 或 mmap 回退）仍计入其字节。
- 这些都是估算值，不是精确堆计数。L1 对单 entry 有硬上限：`get_or_load` / `get_or_load_scoped` 在插入前检查 `memory_bytes()` 是否超过 L1 预算；超过整个预算的 entry 仍返回并服务当前查询，但**不会插入 L1**，每次访问都会 miss 并重新加载，同时 warning 记录该 shard 超过缓存预算、每次查询都会重新加载。该规则同时适用于共享 L1 中的 text 与 vector entry。它避免一个巨大 shard 挤掉所有已驻留 shard，也避免 L1 名义容量失真；映射/地址空间风险仍由每进程 4096 个 mapping 上限与淘汰只 unlink 单独约束（§5.3）。这与 vector 侧原则一致：vector segment 超过 L2 预算 1/4 不缓存，cluster 超过其 L1 cluster 缓存预算时也只服务当前查询而不进入缓存。text shard 若首次以 heap 形式超过 L1，在 L2 填充成功后以 mmap entry 重新打开、私有堆大幅下降，仍可进入 L1。
- 若 P/S/U 规划器覆盖不到任何 split 或覆盖不足 shard 字节的 1/8，text loader 直接走与 cache-off 相同的 loader，而不是共享缓存路径（§5.2）。L1 预算应覆盖热 split，或把 split 目标调小。

### 4.3 统计缓存

- 统计量属于 shard snapshot，没有全局统计缓存。
- `CachedTextShard` 内有四个有界 Moka 缓存：inclusive `CorpusStats`（64 项）、live `CorpusStats`（64 项）、`live_df`（256 个词项）和 `live_base`（1 项）。key 是排序去重后的查询词项（或单个词项），因此共享词项的查询可以复用；Moka `try_get_with` 提供同 key single-flight。
- 查询词项超过 32 个、任一词项超过 1 KiB 或查询词项总字节超过 8 KiB 时绕过统计缓存：缓存同时按项数与字节上限有界。`live_stats_for_terms_excluding` 对每次查询不同，不缓存。
- 在 mutation-backed 或排除主键的 shard 上，显式 term/phrase/boolean/boost 节点请求 live/排除感知统计（或使用调用方传入的统计）；只有 Tantivy 0.26 的 `PhrasePrefixQuery` 直接读取 searcher 语料。
- loader 错误保留为 `Arc<TextError>`，不再转成字符串化的 `Invalid`；错误不缓存，因此失败的查询会重试。
- 统计扫描、检索和 `contains_any_ids` 都在有界 blocking 池上执行（§8）。ES 网关先为每个 shard 计算一次 live 统计并传给 search collector，避免同一批 postings 被重复扫描；单个 mutation-free split 且调用方未传入外部统计时，仍走本地统计快路径。
- 统计缓存随 shard 加载时创建，随 L1 entry 存活；新 commit 从空的统计缓存开始。固定 128 KiB 预留覆盖它们的近似堆开销。

## 5. L2 与 2Q 准入

### 5.1 缓存文件与填充协议

- 一个 `.split` 对象对应 `<LAKESOUL_CACHE_PATH>/index-cache/text/` 下的一个缓存文件，与 vector `segments` 和主键 locator `pk` 共享 `LAKESOUL_INDEX_SSD_BYTES` 预算及全局字节 LRU。
- 只有缓存已启用、且缓存文件长度（`20 + key.len() + split.file_size`）不超过**共享 L2 预算的一半**（`LAKESOUL_INDEX_SSD_BYTES / 2`）时，该 split 才具备 L2 缓存资格。不具备资格的 split 在 split 层直接跳过 L2 lookup：loader 不会为它打开或校验 L2 文件，也不记 L2 miss；它不进入 pending，规划器也不会把它放入 L2。取 1/2 与 vector 规则对应（vector segment 超过预算 1/4 不缓存）：半预算规则按 split 应用，在缓存一个大热 split 的同时为其他 split 或 vector 条目留出空间。split 轮转由 `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` 单独控制，不是缓存容量配置项；要在 L2 缓存某个 split，应把 `LAKESOUL_INDEX_SSD_BYTES` 配到其缓存文件长度的至少 2 倍（默认 1 GiB 预算下，缓存文件超过 512 MiB 的 split 不缓存）。
- 旧目录中超过当前一半上限的 L2 文件不会被 serve，也不会被 lookup 路径 invalidate：lookup 直接跳过，旧文件留在原处（只受正常 LRU/启动清理约束）。如果预算之后增大且该文件仍对 key 有效，后续 lookup 可以重新使用它；真正打开有效文件时发现损坏仍按 §6 处理。
- 填充在 `text` namespace 下写唯一临时文件 `<uuid>.tmp`，fsync（`sync_all`）后原子 rename 为 `<hash>.split`；查询不等待写盘。填充任务运行在进程级 runtime 上，因此 Python native scan 这类调用方丢弃其每次查询的临时 runtime 也不会取消填充。
- L2 写入有界且去重：每进程最多两个并发填充（`TEXT_FILL`），同一 split 路径同时只有一个 in-flight 填充；失败时 pending 会保留以供重试。`busy`、`retry` 与 `dedup` 保留 pending；`fatal` 与 `rejected` 丢弃 pending。
- 跨进程协调使用同目录的 `<hash>.lock.tmp` 锁文件，以 `create_new`（O_CREAT|O_EXCL）创建，由 RAII guard 删除。若锁文件已存在且其 mtime 距现在至少 10 分钟，则视为遗弃锁并接管（删除后重建一次）；若仍被占用，填充返回 busy。拿到锁后：
  - 当前 key 已有有效文件：先全量 `verify_checksums` 再复用，不重写，并记录指纹；
  - 路径上已有其他 key 的有效文件：保留该文件，填充返回 busy；
  - 当前 key 的文件缺失、损坏或截断：通过临时文件与原子 rename 覆盖。
- 锁只串行化 L2 写盘。冷 miss 仍可能被每个进程各自下载一次；stale 锁接管存在 TOCTOU 窗口，可能短暂双写同一 split，但临时文件名唯一且 rename 原子，不会损坏缓存文件。启动清理会删除超过 1 小时的 `.tmp`（包括 `.lock.tmp`）；更年轻的残留锁由 10 分钟 stale 规则接管。

**填充结果**

| Outcome | 含义 | Pending bundle |
|---|---|---|
| `written` | 写入新缓存文件并成功进入 L2 LRU | 已消费 |
| `existing` | 当前 key 的有效文件已存在，全量 CRC 校验后复用；成功进入 L2 LRU | 已消费 |
| `retry` | 临时 I/O、写入或 semaphore 失败 | 保留，等待后续 search 访问 |
| `busy` | 其他进程持锁，或路径属于其他 key | 保留，等待后续 search 访问 |
| `dedup` | 同一 split 已在本进程填充中 | 保留，等待后续 search 访问 |
| `fatal` | 填充任务 join 失败 | 丢弃 |
| `rejected` | `IndexDiskCache` 未接纳该文件（例如共享预算已不足或缓存被关闭） | 丢弃 |

只有成功进入 L2 LRU 的 `written` 填充才累加 `lakesoul_text_cache_fill_bytes_total`；`existing` 复用磁盘上已有字节，不重复计入。

### 5.2 L1 级 2Q

- 只有**逻辑 search 访问**计数：`search_resolved_shard*`、`search_request` 以及网关 search 路径（`search_resolved_shard_filtered`）。metadata 或统计探测（`shard_has_mutation`、`shard_live_stats`、`shard_contains_any_ids`、`open_cached_shard`）不计数，因此冷探测不会触发写盘。
- 计数记录在进程内有界表（4096 项）中，key 为 `(namespace token, prefix, commit_id, split_id)`，只由 L2 放置的 split 推进，不放在 L1 entry 里。清表只丢 2Q 历史，已缓存数据仍然有效。进程内准入与 in-flight 互斥锁对 poison 做恢复。由于计数不在 L1 entry 上，堆形式超过 L1 但具备 L2 资格的 split 仍会累计逻辑访问，并在第二次逻辑 search 访问时填充 L2，即使它从未插入 L1。
- 首次逻辑 search 访问时，L2 缺失的 L2-placed split 从 L3 下载，以内存 bundle 打开，并作为 pending 保留在 split entry 中；此时不写 L2。
- 严格 2Q：只有同一 split 第二次被逻辑 search 访问时才触发异步填充；即使首次访问时 entry 的 `heap_bytes` 超过 L1 预算，也不在首次访问填充。若 L2 已有有效文件，该访问直接命中，无需填充。
- 单 split 缓存文件需 ≤ 共享 L2 预算的一半才可缓存；超半预算的 split 永不进入 pending，也不会被写 L2。
- 某个 split 填充成功后，只丢弃该 split 的 heap-backed L1 entry；下一次访问从 L2 重新打开该 split。大文件映射 payload 此后只占很少 L1，堆读 payload 仍计入。
- 一次性 shard 到不了第二次访问，因此短生命周期 worker 不会写 L2；大于 L1 预算的 split 也只在第二次逻辑 search 访问时填充（严格 2Q，无首次访问例外）。worker 生命周期与构建侧限制见 §10。

**不可缓存 shard 绕过缓存路径。** 当 P/S/U 规划器覆盖不到任何 split 或覆盖不足 shard 字节的 1/8（例如所有 split 都超过 L2 半预算且 L1 也无法固定任何 split）时，规划器返回 bypass。loader 跳过 L1 get/insert 与 2Q 准入路径，直接调用与 cache-off 相同的 loader（`load_uncached`）；各 split 也在 split 层跳过 L2 lookup（不打开/校验 L2 文件，不记 L2 miss）。租约语义不变——需要访问对象存储时，loader 仍按原 provider 取租约，与 cache-off 一致。bypass 判决下 cache-on 不会支付无命中的缓存簿记开销，与 cache-off 同速。Partial 覆盖则不同：固定在 L1 或放入 L2 的 split 省掉其 L3 读取，只有 U split 每次查询读 L3。实际加载结果若超过 L1 预算，仍由 §4.2 的单 entry 硬上限服务当前查询而不插入。

这也是缓存收益的物理边界，与 vector 侧一致：vector segment 超过 L2 预算 1/4 不缓存，cluster 超过其 L1 cluster 缓存预算时不会插入。约 688 MB 的 MS MARCO 单 split 在 L1=500MiB、L2=2GiB 下经 L2 填充以约 133 KiB heap 重开；Phase 1 中同一语料被切成 12 个 split，L2=2GiB 可全部覆盖，L1=500MiB/L2=0 固定 8 个、留下 4 个 U，获得部分加速而非 cache-off 同速（见[§9.3](#93-缓存粒度与后续方向)）。

### 5.3 映射策略

- payload 按大小分别处理：≤1 MiB 每次命中都堆读并校验 CRC；更大的 payload 走 mmap，CRC 规则见 §6。进程内 live mapping 上限为 4096；达到上限或 `mmap` 失败时，回退为堆读并校验 CRC。这样可避免大量缓存 split 耗尽 `vm.max_map_count`。映射数量始终有界，且 L2 淘汰只 unlink 文件，因此 L2 映射/淘汰不会耗尽进程地址空间。L1 的单 entry 硬上限（§4.2）同样避免一个巨大 shard 挤掉已驻留 entry 或让 L1 名义容量失真。
- 进程级 gauge `lakesoul_text_split_live_mappings` 报告上次缓存 shard 打开时采样的 split-bundle mmap 数量（4096 映射上限不变）；旧 commit/L2 mapping 滞留受 L1 LRU 与该上限约束，没有 TTL 清理。
- 堆读 payload 字节计入 L1 记账；映射页属于 OS page cache，不重复计入。`SplitBundle::heap_payload_bytes()` 报告当前使用的是哪种 backing。

### 5.4 启动清理与 lazy adopt

- `IndexDiskCache::global()` 不在首次查询时同步扫描缓存目录，而是启动一次性后台清理线程。
- 清理只删除超过 1 小时的 `.tmp` 文件（包括残留的 `.lock.tmp` 填充锁）和零长度文件；更年轻的 `.tmp` 可能是在途写入。若总量超过容量，则按 mtime 淘汰 untracked 文件，跳过 tracked entry，并在每次 unlink 前再次检查实时 LRU。
- 随后按 mtime 顺序把剩余、本进程可见的 untracked 文件 adopt 进 LRU。当 `used + size > capacity` 时，淘汰最旧的 tracked entry，并在状态锁外 unlink。这样 `used_bytes()` 反映本进程 tracked 的磁盘占用，后续填充在共享预算内淘汰旧文件，避免目录涨到约 2× capacity。查询在首次 L2 命中时也会 lazy adopt 有效文件。
- 创建目录、LRU 淘汰 unlink 和 invalidate unlink 都在缓存状态锁外执行，并在 unlink 前再次检查 live entry，避免删除并发重新插入的文件。
- 淘汰只 unlink；在 Unix 上已打开的 fd、mapping 与 `Arc` 仍然有效，因此已经打开 split 的查询不会被中途失效。
- L2 是覆盖 `segments`、`pk`、`text` 的全局字节 LRU，没有 namespace 优先级或固定配额。当前 L2 淘汰策略仍是 LRU，尚未升级为更强的扫描抗性算法（见 §10）。

### 5.5 PK locator（共享 L2）与稀疏度回退

- `LAKESOUL_INDEX_SSD_BYTES > 0` 同时启用主键 locator；它的 mmap 索引位于同一 `<LAKESOUL_CACHE_PATH>/index-cache/pk`，与 vector segment、text split 共用 `LAKESOUL_INDEX_SSD_BYTES` 预算和全局 LRU。因此 PK locator 虽然不是文本索引缓存，也在同一个共享 L2 池里。
- ES 网关的候选行回表是 DataFusion predicate `pk IN (candidate ids)`（通常约 1,000 个候选）。索引缓存启用时该 predicate 可走 PK locator 的随机行号 take；在 medium/large 表上它会触碰大量 row chunks，可能比顺序扫描更慢（例如约 171k 行表上 ~180 ms 对 ~95 ms；8.84M 行、14 个数据文件、每文件约 67 个 key 时 ~0.9 s 对 ~0.7 s），导致存在可缓存 split 时 ES 在 cache-on 下反而比 cache-off 慢。
- 代码判定（`rust/lakesoul-io/src/pk_locator.rs`）：predicate 路径（`try_build_key_inputs`，含 ES 候选回表）在 `key_count < 16` 时保持点查走索引；`key_count >= 16` 时仅当 `query_rows >= key_count * 100_000` 才使用 indexed take，否则回退 regular scan。secondary-index 候选路径（`try_build_key_inputs_encoded`）保留较低的 `4,096 rows/key` 阈值。处理 lazy work unit 时用 `unit_count` 恢复 query-wide 行数估计，使判定不依赖扫描如何分片。
- 这是通用的行数/键数稀疏度规则，不是 ES 专属逻辑：判定只看行数与键数，与数据文件格式无关（Vortex 与 Parquet 遵循同一规则，缓存本身也不依赖任一格式）。ES 候选回表仍由 DataFusion 执行；该回退保证启用缓存不会让它变慢。

## 6. 完整性与恢复

### 6.1 按路径的校验

每次打开都会校验 LSTX header、footer 与区间布局（区间有序且不重叠、文件名合法、存在 `meta.json`）；下表列出在此基础上额外的 key、size 与 CRC 校验。

| 路径 | payload 处理 | 校验与 CRC 范围 |
|---|---|---|
| L3 下载（L2 miss 或缓存文件无效） | 查询使用的堆上 bundle | size 等于 `split.file_size`；`num_docs` 等于 catalog；打开前校验每个文件的 CRC32 |
| L2 命中，payload ≤1 MiB | 堆读 | LSXC header、key、payload 长度与文件长度；`num_docs`；每次命中都校验每个文件的 CRC32 |
| L2 命中，payload >1 MiB，映射成功（生产 L2 路径） | mmap | LSXC header、key、长度与 `num_docs`；进程内首次打开某个未变化的缓存文件时全量校验一次全部文件 CRC，指纹为 `(path, len, mtime)`（上限 4096 条）；之后同进程加载未变化文件跳过全量扫描；文件被重写（新指纹）会重新校验 |
| L2 命中，payload >1 MiB，达到映射上限或 `mmap` 失败 | 堆读 | 每次命中都校验每个文件的 CRC32 |
| L2 填充复用已有有效文件 | 复用于填充的 bundle | 复用前全量 `verify_checksums`；成功后记录指纹 |
| 低层 `SplitBundle`/`BundleDirectory` 打开映射文件 | 由调用方决定 | 除非已验证或已标记，否则每个映射文件在通过 Directory 首次访问时校验该文件 CRC32（按已打开的 bundle 计）；未被访问的文件在访问前不校验 |

- 生产 L2 打开路径中发现校验失败属于打开阶段失败：invalidate 该缓存文件并从 L3 重新获取，因此坏文件不会留在 L1。
- 失败分类：key 不匹配与 I/O `NotFound` 按 miss 处理且不删除；header/size/结构损坏、打开阶段 CRC 失败以及 Tantivy 打开失败会 invalidate 文件；其他 I/O 失败回退 L3 但不删除。文件只有在通过校验并成功打开后才 adopt 进 LRU，因此损坏或外来的文件不会挤掉有效 entry。
- 首次 L3 下载必须得到可用的 prepared bundle 才会被缓存；size 不符或 CRC 失败会让本次查询报错，而不是缓存坏字节。

### 6.2 映射文件的信任边界

- 大文件映射 payload 在本进程内校验过一次后，后续重载会跳过全量扫描，信任锚点是 `(path, length, mtime)`。如果外部进程在校验后修改缓存文件，同时保持长度和 mtime 不变，该进程之后的加载不会发现变化。这是为避免每次重载都扫描大 split 而做的取舍，不等价于每次命中都校验完整 payload。
- 低层 `SplitBundle`/`BundleDirectory` API 对未访问文件不校验，直到首次访问；若损坏在查询访问时才被发现，该查询返回错误而不会自动重试。生产 L2 路径在打开阶段捕获损坏并回退 L3。
- 小 payload、首次 L3 下载以及填充复用已有文件始终校验全部文件 CRC。正常运行时缓存文件不可变；能够改写 `LAKESOUL_CACHE_PATH` 下文件的主体都在完整性信任边界之内。

## 7. 租约与 GC

### 7.1 懒租约获取

- `IndexLeaseProvider`（`rust/lakesoul-io/src/index/lease.rs`）是缓存 loader 与 metadata 之间的边界。带 metadata 的层实现它并传给 IO 层：SQL 执行器、ES 网关以及 Python/Daft 文本路径（`CatalogTextLeaseProvider`）。执行器还把它传给 global/hybrid 统计、membership 辅助函数和 filtered search；网关把它传给 search 与统计；Python 的全局统计调用 `shard_live_stats_leased`。
- loader 只在 L1 miss 时、读取对象存储之前调用 provider，使用精确 resolved commit（`index_prefix`、`commit_id`、generation、version；文本 provider 将其映射为 `acquire_lease_at(index_prefix, commit_id, ttl, owner)`）。租约持有到整个 load 完成并在 loader 返回时释放。L1 命中绝不调用 provider，也不访问对象存储。
- L1 miss 即使 split payload 随后命中 L2 也会先取租约：loader 尚未检查 L2，还可能读取 mutation 侧车或回退 L3。对 mutation-backed shard，在 view L1 miss 时，mutation 链会在同一租约下先加载，其实际 `estimated_heap_bytes()` 会传给 L1 规划器；warm view L1 hit 跳过规划与 mutation 侧车读取，split entry 也命中 L1 时不取租约。租约在每次 load 开始时获取一次，而不是每个 split 各取一次。
- 精确 resolved commit 已不存在（例如已被 GC 回收）时，`acquire_lease_at` 返回无租约；缓存 loader 将其视为致命错误并 fail closed，与 metadata 错误一样不会在没有精确 commit 租约的情况下读取对象存储（SQL 的 prefix+tail hybrid 在可降级时回退精确扫描，其他 reader 返回错误）。错误会带 commit 与 prefix，调用方可重新解析或重建后重试。租约保护的是本次 load；它并不保证已经回收的 commit 仍可从 L3 读取。
- 把获取下沉到 loader 消除了此前“调用方探测”方案的竞态：在“entry 已加载，可跳过租约”与实际打开之间，entry 可能被淘汰或替换，reader 就会在没有租约的情况下读取对象存储。因此生产调用方不再探测 `is_loaded_scoped`，也不再在 reader 配置中预取文本租约。
- Python/Daft 用 `resolve_text_index_shards` 解析文本 commit（不取租约），L1 miss 时由缓存 loader 懒取租约；`_sync_reader`/`_one_reader` 通过 `with_index_lease_provider` 传入 provider，`_text_global_stats` 不再预取文本租约。向量路径保持原有的 pinned checked read lease，行为不变。
- 维护构建器通过不计数的 `open_cached_shard` 打开 base shard，且不传 provider，因此构建过程不取读租约。纯文本 Python scan 仍使用每次调用创建的 runtime；文本租约在缓存 loader 内 drop，释放在当前 runtime 上 fire-and-forget，无 runtime 时由租约 TTL 兜底。

### 7.2 与 GC 的交互

- catalog GC 在删除被取代的 generation 前会检查读租约和 `gc_grace_seconds` 宽限期；`gc_enabled`、`gc_grace_seconds`、`gc_keep_generations` 见[配置](configuration.md)，周期 sweep 见[索引管理](index-management.md)。L1 entry 驻留期间不持有租约：热查询不会钉住对象存储中的 generation，因此 GC 不会被缓存阻塞。
- 查询需要加载（L1 miss）时，loader 的临时租约覆盖本次读取。加载完成、entry 驻留后，后续查询直接从 L1 服务，不再取租约。L2 文件是本地副本，不参与对象存储 GC 决策。
- 从对象存储删除旧 generation 既不影响已持久化的 L2 文件，也不影响已打开 mapping 的查询；L2 文件由共享 LRU 回收。重建后旧 split 会保留，直到读租约释放且宽限期结束。
- L2 key 含 split id，新 commit 会生成新 split，因此新 generation 不会复用旧 split 的缓存文件；旧文件由共享 LRU 自然老化淘汰。

## 8. 资源隔离与可观测性

### 8.1 内部并发上限

| 限制 | 值 | 约束范围 |
|---|---|---|
| text blocking 工作（`TEXT_BLOCKING`） | 8 | 统计扫描、检索、`contains_any_ids`、CRC 校验与 index open，通过 `spawn_blocking` 执行 |
| L3 split 下载（`TEXT_FETCH`） | 8 | split 下载的并发对象存储 GET |
| L2 填充写盘（`TEXT_FILL`） | 2 | 并发异步填充 |
| 多 split 打开 | 8 路 buffered | 单次 shard load 内的并行 split 打开 |
| live split mapping | 4096 | 每进程映射的 L2 payload 数量；超限回退堆读 |
| 已验证文件指纹 | 4096 | `(path, len, mtime)` 记录的有界 Moka |
| 2Q 准入表 | 4096 | `(namespace token, prefix, commit)` 计数 |
| 每 shard 统计缓存 | 64 / 64 / 256 / 1 | inclusive / live / `live_df` / `live_base` 项数 |
| 缓存查询词项 | 32 项 / 1 KiB 单词项 / 8 KiB 总字节 | 超过任一限制的查询绕过统计缓存 |

这些是内部资源上限，不是缓存容量配置项，也不改变缓存容量的公平共享。它们避免冷 text 流量占满 vector 查询共用的 Tokio worker 或对象存储连接。填充是异步的，运行在进程级 runtime 上；触发填充的查询不等待写盘。

### 8.2 指标

| 指标 | 范围 | 含义 |
|---|---|---|
| `lakesoul_index_cache_hits_total`、`lakesoul_index_cache_misses_total`、`lakesoul_index_cache_evictions_total` | L1 全局 | 既有的共享索引缓存计数器 |
| `lakesoul_index_cache_hits_by_kind_total{kind="text\|vector\|unknown"}`、`lakesoul_index_cache_misses_by_kind_total`、`lakesoul_index_cache_evictions_by_kind_total` | L1 per-kind | kind 从 key 首段解析；legacy 或无法识别的 key 归 `unknown`。淘汰计数包含容量淘汰与替换淘汰，不包含显式 invalidate。 |
| `lakesoul_text_split_cache_hits_total`、`lakesoul_text_split_cache_misses_total` | text L2 | L2 查询命中/未命中；缓存关闭或没有缓存路径时不计数；key 不匹配、I/O `NotFound` 与无效文件计为未命中 |
| `lakesoul_text_split_live_mappings` | text split mapping，进程 gauge | 上次缓存 shard 打开时采样的 split-bundle mmap 数量；4096 映射上限不变；滞留受 L1 LRU 与 mapping 上限约束，无 TTL 清理 |
| `lakesoul_text_cache_fill_total{outcome="written\|existing\|retry\|busy\|fatal\|rejected\|dedup"}` | text 填充 | 每个填充结果累加一次 |
| `lakesoul_text_cache_fill_bytes_total` | text 填充 | 仅成功进入 L2 LRU 的 `written` 填充所写字节数 |

- 这些计数器统计的是缓存访问次数，不是逻辑查询数：一次 SQL、PG 或 ES 查询可能访问 L1 或 L2 多次（例如先统计再检索）。T10 的命中率表因此使用访问计数。
- L1 没有 namespace 维度，也没有 per-kind 配额；per-kind 拆分只用于观测。`IndexDiskCache::used_bytes_in(namespace)` 只报告本进程在该 namespace 下 tracked 的字节数。
- 设置 `LAKESOUL_VECTOR_SEARCH_PROFILE` 后，进程会打印 `[cache] hit/miss`（entry bytes 与 capacity）以及 `[cache] l2 hit/miss`（缓存 key 与 capacity）日志。
- namespace 维度指标与跨进程 L2 计量仍是缺口（§10）。

### 8.3 配置与容量规划

| 变量 | 默认值 | 作用 |
|---|---|---|
| `LAKESOUL_CACHE_PATH` | `lakesoul_cache_dir` | 统一磁盘缓存根目录；共享索引缓存位于 `<root>/index-cache`，包含 `segments`、`pk`、`text` namespace。需可写且有足够容量；生产建议使用绝对路径 |
| `LAKESOUL_CACHE` | 未设置 | `0`/`false`/`off` 同时关闭 L1 与所有磁盘缓存层（含 text L2）；未设置时按默认配置启用 |
| `LAKESOUL_INDEX_SSD_BYTES` | `1GiB` | L2 共享预算，覆盖 vector segment、主键 locator 与 text split；`0` 关闭 L2 |
| `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` | `64MiB` | 有序非 CDC 文本构建中单个不可变 split 的目标 bundle 大小；支持字节或 `KiB`/`MiB`/`GiB`；`0` 关闭轮转。CDC 与无序 fallback 构建保持单 split |
| L1 自适应预算 | 机器/cgroup 内存的 40%，clamp 到 1–32 GiB | 其中 cluster（已加载 shard）池占 90%，即 L1 容量；可用 `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` 覆盖 |
| `LAKESOUL_VECTOR_SEARCH_PROFILE` | 未设置 | 设置后打印 L1/L2 命中/未命中诊断日志 |
| `LAKESOUL_TEXT_SPLIT_CACHE_DIR` | 已移除 | 旧的独立 text 缓存；设置时 warn 一次后忽略 |
| `LAKESOUL_INDEX_SSD_DIR` | 忽略 | 旧索引缓存目录；索引缓存现位于 `LAKESOUL_CACHE_PATH` 下 |

**容量规划建议**

- L1 容量要覆盖热 vector entry 与被覆盖 text split 的私有堆（view、prepared-reader 估算、堆读的 L2 命中或 L3 bundle、mutation 链、每 shard 128 KiB），或把 split 目标调小。L1 对单 entry 有硬上限：超过整个 L1 预算的 entry 只服务当前查询、不会插入（§4.2）。Phase 1 多 split 构建下，L1 在预算内固定剩余 split 中最大的那些，放不下的 split 不缓存（U）。例如默认 64MiB 目标下，MS MARCO 的 12 个 split 在 L1=500MiB/L2=2GiB、L2=1GiB 或 L1=2GiB/L2=0 下可全部覆盖；L1=500MiB/L2=0 固定 8 个、留下 4 个 U，获得部分加速而非 cache-off 同速（§9.3）。
- L2 容量（`LAKESOUL_INDEX_SSD_BYTES`）要覆盖热 vector segment + 热 text split + 主键 locator。单 split 缓存文件必须 ≤ 预算一半；L2 按大小优先接收合格 split，放不下的 split 固定在 L1 或留作 U。要缓存某个 split 到 L2，应把预算配到其缓存文件长度的至少 2 倍（默认 1 GiB 下，缓存文件超过 512 MiB 的 split 不缓存）。`LAKESOUL_TEXT_SPLIT_TARGET_BYTES` 控制 split 大小；支持范围为 64–128MiB，小于 1MiB 的目标会让 L2 payload 走 heap 而非 mmap，不推荐。只有当 P/S/U 规划器覆盖不到任何 split 或覆盖不足 shard 字节的 1/8 时，loader 才绕过缓存（§5.2）。`LAKESOUL_INDEX_SSD_BYTES > 0` 同时启用 PK locator，其稀疏 predicate 回退见 §5.5，预算同池。
- text 容量绝不单独配置。若两类热集之和超过共享预算，扩大现有预算或拆进程。
- `LAKESOUL_CACHE=0` 同时关闭两层。想减少磁盘占用但保留缓存时，可调低 `LAKESOUL_INDEX_SSD_BYTES`，或在空闲时清理共享目录；不要在进程正在使用缓存文件时删除目录。

## 9. 性能与验证

缓存设计基线为[性能基准](benchmarks.md)中的 T10-6：2026-12-30 在 Phase 1 之前的代码上对五个 T10 数据集全部重跑缓存大小矩阵。Phase 1 多 split 实测（同一批数据集）见 §9.3。早期 2026-12-29 的 T10 矩阵与中途的 SciFact 单集复测（T10-5）在性能基准页保留为历史缓存构建结果；它们早于严格 2Q、单 split 半预算、L1 单 entry 硬上限、uncached loader 直通与 PK locator predicate 稀疏度回退。

### 9.1 最终五数据集缓存大小实测（T10-6）

T10-6 是 **Phase 1 之前的单 split 基线**；Phase 1 实测见 §9.3。五个数据集（`scifact`、`trec-covid`、`t2retrieval`、`msmarco-passage`、`mmarco-zh`）均使用真实 MinIO 上的初始单 split 索引与四个入口（Python native、DataFusion SQL、`pg_endpoint`、ES 网关）测量；运行严格串行，一次只跑一个数据集/配置/入口进程。默认配置为 L1=500MiB / L2=2GiB；`off` 为 `LAKESOUL_CACHE=0`（每次查询都从 MinIO 重新读取 `.split`）。

| 数据集 | 初始 split | 默认配置 ID-only 加速（native/SQL/PG） | ES 默认配置 | 最佳 ID-only 加速 |
|---|---:|---:|---:|---:|
| SciFact | 1.4MiB | 1.66–1.89× | 1.10× | 1.70–1.90× |
| TREC-COVID | 27.7MiB | 2.32–5.04× | 1.51× | 2.35–5.04× |
| T2Retrieval | 57.0MiB | 12.54–17.69× | 1.26× | 12.64–17.81× |
| MS MARCO | 656.7MiB | 23.43–43.10× | 3.22× | 23.53–43.10× |
| mMARCO-zh | 721.3MiB | 36.43–65.50× | 3.25× | 36.69–65.50× |

- **所有可缓存配置均提升每个入口。** 可缓存配置（L1 能容纳 shard 的堆形式，或 L2 能容纳 split 且填充后 entry 可进入 L1）全部 >1×；ES 也在所有可缓存配置上提升。完整逐入口 QPS/p50 表见 [Benchmarks T10-6](benchmarks.md#t10-6-最终代码五数据集缓存大小实测2026-12-30)。
- **不可缓存配置与 off 同速。** 当 L1 小于 `sum(split.file_size)` 且没有任何 split 能进入 L2 半预算时，cache-on 实测为 off 的 0.95–1.04×（运行/查询波动范围内），不宣称加速。这是缓存收益的物理边界：缓存要产生收益，需要某一层能保留 shard。默认预算下 8.8M 的 split 可经 L2 缓存，尽管堆形式超过 L1=500MiB。
- **ES 回退已修复。** 旧 T10 的 L2-on ES 回退（TREC-COVID 0.73×、T2Retrieval 0.89×）来自 PK locator 在 `pk IN` 候选回表上的随机行号 take，而非 text 缓存本身；predicate 稀疏度回退（§5.5）修复了该问题。T10-6 中 ES 所有可缓存配置均提升，但 HTTP、DataFusion 候选回表与校验仍使其收益小于 ID-only 入口。
- **结果一致性。** 每个入口的每种缓存配置/模式都与其自身 `off` 逐查询一致（exact-order 与 set-equal 均 100%）：SciFact 300/300、TREC-COVID 50/50、T2Retrieval 100/100（ES 20/20）、MS MARCO 50/50（ES 20/20）、mMARCO-zh 50/50（ES 20/20）。ES 与 native 的排序仍因网关 BM25/IDF 与候选集口径不同而不同（见 T9）。
- **小/中数据集加速上限来自固定查询开销。** 例如 TREC-COVID native 缓存后 p50 约 13.0ms、off 为 31.6ms（理论上限约 2.4×）；10×+ 的收益出现在 off 需反复读取并打开整个 split 的场景（T2Retrieval、MS MARCO、mMARCO-zh）。

### 9.2 方法、覆盖范围与限制

- **方法。** 每个数据集只构建一次初始单 split 索引（`build_text_index()`，ES 另有自己的表），矩阵只改变 L1/L2 预算。L1 由 `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` 控制，L2 由 `LAKESOUL_INDEX_SSD_BYTES` 控制。`off` = `LAKESOUL_CACHE=0`；`cold` 从空 L2 目录开始；`warm1` 是在同一 L2 目录上的新 worker 进程；cold 在 warmup 后等待异步 2Q 填充完成再计时。查询数为 SciFact 300、TREC-COVID 50、T2Retrieval 100、MS MARCO 50、mMARCO-zh 50（ES 在 T2Retrieval、MS MARCO、mMARCO-zh 取 20 条）。
- **覆盖。** L1 尺寸 1MiB/16MiB/500MiB/2GiB，L2 尺寸 0/1MiB/8MiB/256MiB/2GiB。SciFact、TREC-COVID、T2Retrieval 跑全部 11 组；MS MARCO、mMARCO-zh 跑 6 组（`off`、4 组代表性可缓存配置与不可缓存 `L1=500MiB/L2=0`），因为小 L2 尺寸放不下其 656.7/721.3MiB 单 split，由较小数据集覆盖。不要把 8.8M 结果读成跑过全部 11 组配置。
- **限制。** 单 bucket、单进程、各入口顺序查询；没有并发写/维护、没有多进程共享 L2、没有高 churn 或多 shard 运行。L1 命中率被工作负载放大；绝对 QPS 不能跨入口比较（ES 含 HTTP 与候选回表/校验），也不能与 T8/T9 比较（构建路径、缓存状态、查询采样与数据文件数不同）。
- **构建范围。** T10-6 测的是 Phase 1 之前的最终行为：严格 2Q、单 split 半预算、L1 单 entry 硬上限、uncached loader 直通、不合格 split 跳过 L2 lookup，以及 PK locator predicate 稀疏度回退。T10-5 与旧 T10 表格属历史结果，早于这些改动；Phase 1 多 split 行为见 §9.3。

### 9.3 缓存粒度与后续方向

payload 缓存单位仍是**不可变 split**：一个 `.split` 对象对应一个 L2 缓存文件和一个 per-split L1 entry（另有一个很小的 shard view），split 的 payload 要么缓存、要么不缓存。Phase 1 之前的 T10 基线中，初始单 split 大小分别为 1.4MiB（SciFact）、27.7MiB（TREC-COVID）、57.0MiB（T2Retrieval）、656.7MiB（MS MARCO）、721.3MiB（mMARCO-zh）；Phase 1 以 64MiB 为目标切分有序构建，分别产生 1/2/2/12/13 个 split。整 split payload 缓存让 I/O 与元数据路径保持简单（冷 miss 一次整对象 GET、一个缓存文件、一次 mmap/open、无按块索引元数据），也让准入规则易于推理：split 必须能进入共享 L2 预算的一半（或经 L2 mmap entry 重开后能进入 L1），超过 L1 预算的 entry 永不插入；两层都放不下时，该 split 不缓存、每次读 L3。Phase 1 在此基础上增加确定性 P/S/U 放置与 per-split entry（见下文）；payload 级部分/range 缓存仍是后续工作。

**实测 split 构成。** 一个 split bundle 内含多个独立的 Tantivy 文件。T10 配置（`with_positions=false`、`stored=false`）下，一个 TREC-COVID split 的构成为：`.idx`（posting lists）87.9%、`.term`（term dictionary）8.5%、`.store` 2.4%、`.fieldnorm` 1.2%，`.pos`/`.fast` 几乎为 0。作为对照，`with_positions=true` 的样本中 `.pos` 占 43.5%、`.idx` 36.5%、`.term` 18.9%。因此对 T10 这类索引，分离 stored payload 或 positions 并不能显著缩小主体字节，posting 文件占绝对主导；而在默认开启 positions 的配置中，positions 是普通 BM25 查询不需要的大块可选数据。

**与 vector 的类比及物理边界。** vector 查询只探测 `nprobe` 个 cluster/segment，因此 cluster 元数据可常驻 L1，实际只访问一小部分 segment。穷尽式 BM25 查询不同：它需要每个 split 中查询词的 postings 与 fieldnorm，以及 top-k 文档的 stored fields/PK 列；但不读取其他词的 postings 和非 top-k 文档的 stored fields。因此 text 的“可选择性”来自 term/block 级偏移，而不是 cluster 级元数据。仅把元数据/统计常驻 L1 不能消除 656.7MiB shard 在 L1=500MiB/L2=0 下对 ranking 字节的读取：这类 split 的字节主要是 posting payload；L2=0 时没有本地 payload 层可供按页懒加载。把确定性子集的 split 固定在 L1 仍能省掉该子集的 I/O（即下文的 partial acceleration），但未覆盖 split 仍需从 L3 读取。反过来，L2 启用时，mmap-backed L2 缓存文件已经借助内核 page cache 按页懒加载，重开后的 L1 entry 也很小（8.8M split 约 133KiB heap）；这正是 8.8M 数据集在 L1=1MiB/L2=2GiB 时已达到与 L1=500MiB/L2=2GiB 接近的 23–65× 的原因。Phase 1 之前剩余的大预算边界主要来自单 split 的 L2 半预算：L2=1GiB 时 656.7/721.3MiB 单 split 超过一半预算，完全不会被缓存。

**已实现 Phase 1：多 split 写入、per-split L1/L2 与 P/S/U 放置。** 严格按主键有序的构建现在会按可配置目标切成多个不可变 split（`LAKESOUL_TEXT_SPLIT_TARGET_BYTES`，默认 64MiB；`0` 关闭轮转）。同一次构建的 split 共享 build id、part 序号与 key 边界；覆盖、CDC 与 mutation 证明会校验完整 build group，因此多 split commit 仍遵守既有的 exact-cover/index-only 安全规则，旧单 split catalog entry 继续兼容。无序 fallback 构建和 CDC 构建（full rebuild 与 delta）仍只发布一个 split。

shard 缓存拆成一个小型 **view entry**（split 描述、放置计划、mutation chain 与统计缓存）加 **每个 split 一个 keyed L1 entry**。放置计划由缓存预算确定性计算：L2 先按大小接收满足单 split 半预算条件的 split，其余 split 在容纳得下 view 与 L2 entry 的前提下按大小固定在 L1，剩下的 split 明确不缓存（U），每次查询直接读 L3。P∪S 覆盖全部 split（可来自 L1、L2 或两层混合）为 Full；只覆盖一部分为 Partial（其余为 U；覆盖低于 1/8 时回退 bypass）。S split 沿用 2Q 填充与 mmap 重开，填充成功只 invalidate 该 split 的 L1 entry。**读时合成（Phase 1.5，见下）** 取代了早期的 per-split 搜索：多 split shard 始终在读取时合成为一个 shard 级 `Index`/`Searcher`，不再有 per-split top-k 截断/合并。

**读时合成前的 Phase 1 实测（历史，2026-12-30）。** 这些数字测于读时 shard 合成之前，当时多 split shard 分别检索各 split。T10 实测（64MiB 目标、plain BM25 查询、非 CDC 共享表）：SciFact 保持 1 个 split；TREC-COVID 与 T2Retrieval 各 2 个；MS MARCO 12 个（总索引 718.3MB，较单 split +4.3%，构建 122.3s），mMARCO-zh 13 个（802.5MB，+6.1%，构建 324.4s）。所有缓存配置与 cache-off 的逐查询结果均 exact-order 一致且集合相等。MS MARCO native QPS：L2=2GiB 53–54（原 29–30），L1=2GiB/L2=0 53.8（原 29.8），L2=1GiB 54.3（旧实现约 1.3 bypass），L1=500MiB/L2=256MiB 54.0（Full），L1=500MiB/L2=0 6.4（旧 bypass 约 1.3）。mMARCO 同趋势（L2=2GiB 约 70 对 44；L2=1GiB 约 69 对 1.2 bypass；L1=500MiB/L2=0 4.7 对 1.2）。cache-off 也变快（MS MARCO 2.3 对 1.3 QPS，mMARCO 2.1 对 1.2）。只要还剩一个 U split，其 L3 拉取字节数与延迟就会主导：mMARCO 上 L1=256MiB/L2=512MiB 仅剩一个 31.8MB U split 时为 28 QPS（全量命中 70）；L1=500MiB/L2=256MiB 同样只剩一个 U split，但该 split 为 63.8MB（largest-first 贪心先让 L2 选入 3 个大 split，再用 33.1MB split 填满剩余容量），QPS 降到 11.1；L1=128MiB/L2=512MiB（三个 U split，合计约 153MiB）为 7.4。小数据集持平或更快；SciFact 在 ±4% 内。

**后续方向（Phase 1 未实现）。** 整个 shard 的 split 集合能放进 L2 时，仍应使用整 split L2 mmap 路径：内核 page cache 已提供懒加载，且对象存储请求数更少。以下两个阶段仍是提案：

1. **lazy range directory**：利用 Tantivy 的按词 `postings_range`/`positions_range` 和只读 lazy `Directory`，L1 保留 term dictionary、fieldnorm、fast fields、metadata，只取查询词的 posting range（短语查询才取 positions，请求 stored 文本时才取 store）。它把 U 的 L3 读取降到查询词 posting 级别，是在小 L1 或无 L2 时超越 pinned 子集的路径；收益取决于一次查询实际触碰多少 `.idx`，启用前必须先实测。
2. **对超长 posting list 的块级读取和 L2 block cache**：只有数据证明值得时才做。

Phase 1 仍让 CDC 表（包括 ES gateway benchmark 使用的 CDC 表）保持单 split 索引，因此它们尚不能获得多 split / L2=1GiB 的收益；ES/CDC 的专门优化留待下一轮。Phase 1 的已知边界还包括：largest-first 贪心放置并非最优装箱，可能比更好的 L2 子集留下更大的 U split；小于 1MiB 的 split target 会让 L2 payload 读入 heap 而非 mmap，不推荐使用；在 view L1 miss 时，规划器会预留已加载 mutation 链的估算堆占用，这会占用 L1 放置预算并可能减少能容纳的 split 数。Phase 1.5 消除了 shard 内的 per-split 排序边界；跨多个 hash bucket 的显式语法按设计保留 shard-local 统计。完整内部设计记录与详细基准捕获保存在开发记录中；本页汇总实现、实测与已知边界。

**Phase 1.5：读时 shard 合成（2026-12-31 已实现）。** 多 split shard 现在始终在读取时将全部 split segment 合成为一个 shard 级 Tantivy `Index`/`Searcher`；没有环境开关或新用户参数，单 split 路径不变。多 split 的 split entry 只保留不可变 `SplitBundle`（不再保存 per-split `PreparedTextIndex`）。Full 放置只有在规划器的保守 L1 准入检查通过时才在 shard view 中保留一个 composed reader：view 基础 + 已加载 mutation 链的估算堆占用 + composed reader 估算 + 全部 split entry 固定估算 + L1 split 与 ≤1 MiB L2 split 的计费 payload 双份（view + split entry）。否则放置仍为 Full、split entry 继续缓存，但每个查询构建 transient composed reader 并在查询后释放。对 mutation-backed shard，在 view L1 miss 时，mutation 链先用同一懒读租约加载，规划器预留其实际 `estimated_heap_bytes()`；warm view L1 hit 跳过规划与 mutation 侧车读取，split entry 也命中 L1 时不取租约。准入的 reader 与当前 bundle 分配绑定：当 L2 填充/重开或 L1 淘汰/重开产生新 bundle 时，下一次查询重建并替换该 reader，释放旧 reader 及其映射，而不是继续返回陈旧快照。同一 view snapshot 上，保留 composed reader 时并发冷 composed 构建按 view snapshot 串行化：一个查询构建 reader，其余查询等待并共享它；未保留时每查询构建 transient reader。冷、Partial 与 Bypass 放置也使用 query 级 transient composed reader。缓存预算、2Q、P/S/U、commit 准入与重启规则不变。共享 payload 仍保守双计，不会少记内存，但 L1 预算紧张时可能禁用 composed-reader 缓存。

所有查询语法的 BM25 统计量与 top-k 现在都以合成后的 shard 为边界，旧的 per-split 排名/分数漂移已消除。在 mutation-backed 或排除主键的 shard 上，普通查询使用 live/排除感知统计，显式 term/phrase/boolean/boost 节点也使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移。Tantivy 0.26 的 `PhrasePrefixQuery` 忽略外部 `Bm25StatisticsProvider`，直接从 searcher 打分，因此短 phrase-prefix 的 BM25 仍使用 shard 级 inclusive searcher 语料（命中仍按 mutation/exclusion 过滤）；少量短前缀残余也来自 per-segment `max_expansions` 与并列截断，而非 per-split BM25 统计。SQL/Python/ES 的普通查询仍使用跨 shard 全局/live 统计（直接多 shard benchmark 使用合并后的 live 统计）。显式语法按设计保留 shard-local 统计，因此跨多个 hash bucket 时仍可能与单一全局索引不同（显式语法没有跨 bucket 全局统计）。

在 SciFact（5,183 文档，39 splits，128KiB target）、TREC-COVID（171,332 文档，9 splits，8MiB target）、T2Retrieval（118,605 文档，21 splits，8MiB target）与 MS MARCO 1M（9 splits，16MiB target）上实测：plain qrels 与单索引精确基线一致。SciFact plain qrels 为 Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10 0.6611，2,100 条 plain+explicit 查询的 exact top-k recall 为 0.9982；TREC-COVID plain nDCG@10 为 0.5710。TREC-COVID 热缓存 QPS 约 942（单 split 基线 481），T2Retrieval 约 551，MS MARCO 1M 约 667。Benchmark 报告 `recall_at_10`、`dcg_at_10`、`ndcg_at_10`（IDCG@10）、`recall_at_100`、`mrr_at_10`。cache-off 与 Partial 放置对极小 split 仍更慢，因为每次查询都要打开全部 segment reader。8.8M T10 矩阵与完整四入口矩阵未用读时合成重跑。

### 9.4 测试与 benchmark 的覆盖边界

缓存模块的单元测试覆盖本页的契约：同 commit 并发 single-flight、旧 commit 不驱逐/替换新 entry、loader 错误隔离、invalidate 等待 in-flight load、keyed header/key/长度/截断拒绝、映射 payload 的按文件懒 CRC、填充锁互斥与 stale 接管、复用已有有效文件、损坏文件替换、超过 L1 预算的 entry 只服务当前查询而不插入，以及 L1/L2/fill 指标计数。Phase 1 还覆盖 build group 的覆盖/CDC/mutation 证明、P/S/U 规划器不变量、per-split 2Q/fill 与 keyed L1 缓存、多 split 与 cache-off 的 exact-order 一致性，以及各调用点的 group-aware proof。Phase 1.5 增加读时合成 shard 的一致性测试、composed reader 复用与 L2 重开/L1 淘汰后的重建/释放检查，以及 benchmark 的 qrels/保真指标。加固轮次还覆盖显式 live/排除感知统计（含 excluded 主键）、已加载 mutation 堆估算的规划器记账与 composed-cache 准入、并发冷 composed 构建共享，以及 warm view L1 hit 复用预加载 mutation 状态且不重读侧车/不重新取租约。`lakesoul-io` 的 text 单测与 e2e 套件已在 default、cache-off、1MiB/2GiB、64KiB/2GiB、500MiB/L2-off、16MiB/256MiB 缓存预算下运行；DataFusion text 套件在 default、cache-off、1MiB/2GiB、500MiB/L2-off、16MiB/256MiB 下运行，并在强制 4KiB split target 下也全部通过。

仍未覆盖的项：ES/CDC 的多 split 优化留待后续（ES benchmark 表使用 CDC，因此仍为单 split）；缺少多 split shard 的高并发多查询吞吐或 vector+text 混合基准；T10 上未对比 64MiB 与 128MiB 目标；mutation 密集的多 split shard 未做基准；没有多进程共享 L2 的实测；keyed 容器校验成本与懒租约的 QPS 收益未单独测量；8.8M T10 与完整四入口矩阵未用读时合成重跑；Phase 2 lazy range 尚未实现。完整表格、采样口径与已知问题见[性能基准](benchmarks.md)。

## 10. 实现边界与遗留限制

- **混合检索尚未接线。** `RetrievalSnapshot` / `RetrievalSnapshotKey`（`index/snapshot.rs`）定义了共享边界（TTL 上限 60 s、每表 2 个 / 全局 8 个、`ensure_valid` 校验过期与租约、key 含 store identity、租约在锁外 drop），但没有生产调用方，也未纳入 hybrid 查询计划。当前 vector 与 text 查询仍各自解析并获取租约；候选 union 后只精确回表一次仍是后续工作。
- **没有 per-kind 配额或 namespace 指标。** L1 是共享 Moka 池（TinyLFU 准入），L2 是共享字节 LRU，没有 per-kind 配额或优先级。L1 的 hit/miss/eviction 可按 kind 拆分，但没有 namespace 维度，也没有 L2 namespace 指标；`used_bytes_in(namespace)` 只报告本进程 tracked 字节。
- **共享热集可能超出预算。** vector 与 text 的热集之和超过共享 L1 或 L2 预算时，任何准入策略都无法保证两边都维持满 QPS；需要扩容现有容量，或在部署上拆进程/拆实例。per-kind 隔离不是缓存配置项。
- **L2 计量、清理与 adopt 按进程进行。** 共用缓存目录的多个进程不共享 `used_bytes`，各自执行启动清理/adopt，总磁盘占用可能超过单进程的 `LAKESOUL_INDEX_SSD_BYTES`。跨进程 `.lock.tmp` 只协调单个 split 的写盘；冷 miss 仍可能被每个进程各下载一次，stale 锁接管存在 TOCTOU 窗口，可能短暂双写（临时文件名唯一 + 原子 rename，不会损坏文件）。启动清理删除超过 1 小时的 `.tmp`（含 `.lock.tmp`）；更年轻的残留锁由 10 分钟 stale 规则处理。清理与查询并发时存在短暂的重新下载窗口。
- **L1 记账是近似值，但单 entry 有硬上限。** prepared-reader 估算、mutation 估算与固定 128 KiB 统计缓存预留都是近似；payload 字节按实际 backing 计算。多 split Full 放置还在准入检查中加入 composed reader 估算、保守双计的共享 payload（view + split entry）与已加载 mutation 链的估算堆占用；L1 预算紧张时可能保留 split entry 但禁用 composed-reader 缓存。`memory_bytes()` 超过 L1 预算的 entry 只服务当前查询、不会插入，因此不会挤掉已驻留 entry 或让名义预算失真；它每次访问都重载并记录 warning（§4.2）。L1 应按热 shard 配置，或拆分 shard。
- **旧 commit/L2 mapping 滞留无 TTL 清理。** view/split 的 L1 key 含 commit，旧 commit 仅随 Moka LRU 与 4096 mapping 上限回收。L2 淘汰只 unlink 文件，仍被 live mapping 钉住的块在 mapping 释放前保留。`lakesoul_text_split_live_mappings` 可观测上次缓存 shard 打开时采样的 mapping 数，但没有按 commit/TTL 的主动清理或 L2 驱逐订阅。
- **不可缓存 shard 绕过缓存。** 若没有任何 split 能进入 L2 半预算且 shard 的最小堆超过 L1，text loader 直接调用与 cache-off 相同的 loader，租约语义不变；两层都无法保留时，cache-on 不会比 cache-off 更慢（§5.2）。
- **映射文件校验信任指纹。** 大文件映射缓存文件在 `(path, length, mtime)` 指纹未变时，每进程只做一次全量校验；校验后若外部篡改同时保持长度和 mtime 不变，后续加载不会发现。低层 `SplitBundle` API 对映射文件按文件在首次访问时懒校验，若在该访问中发现损坏，本次查询失败。大文件不做每次命中的全量 CRC，是为降低重载延迟而刻意做的取舍。
- **opaque store 不跨进程共享 L2。** 没有可靠 backend 身份的 store 使用 `v1|mem:<token>`；隔离比共享持久化 key 更安全，但重启后无法复用其 L2 entry。解析器只识别已知的 LakeSoul 包装层；其他包装或注册时未登记身份的 store 会退化为 opaque 身份。
- **路径 hash 碰撞被处理但未被消除。** L2 路径使用 64-bit FNV-1a。碰撞按 miss 处理（填充时返回 busy），保留其他 key 的文件；它不会读错 split，但碰撞的 key 可能反复回源。该 hash 不是密码学 hash。
- **构建器与 worker 边界。** 维护构建器只上传 split，不写 L2，也不做 tee warm；其 base open 通过不带 lease provider 的 `open_cached_shard` 执行，不取读租约（由 GC 宽限期与维护协调保护构建读取）。只查询一次性小 shard 一次的进程到不了 2Q，不会写 L2；严格 2Q 下超预算 shard 也只在第二次逻辑 search 访问时填充；单 split 缓存文件超过共享 L2 预算一半时永不写 L2；L1 与 L2 半预算都放不下时直接走 uncached loader。进程立即退出会丢失 L1 和未完成的填充。
- **租约边界。** resolved commit 已被回收时 `acquire_lease_at` 返回无租约，缓存 loader fail closed 而不是继续执行（SQL 的 prefix+tail hybrid 在可降级时回退精确扫描）。纯文本 Python scan 保留每次调用的 runtime；text 租约释放为 fire-and-forget 并以 TTL 兜底，vector commit 仍保持 pinned checked read lease。L1 驻留不钉住租约，因此热查询不会阻塞 GC。
- **旧格式/旧输入。** 旧的独立 text split 缓存目录不再读取；设置旧 `LAKESOUL_TEXT_SPLIT_CACHE_DIR` 时 warn 一次后忽略，`LAKESOUL_INDEX_SSD_DIR` 也被忽略。共享 `text` namespace 中不带 `LSXC` header 的文件（如中断写入或非缓存文件）会校验失败并被 invalidate、重新获取。旧格式 split 以及其他 CDC change column 构建的 split 仍回退精确校验；缓存不改变证明或可见性规则。
- **统计缓存与进程内状态。** 错误不缓存，因此失败的统计查询会在重试时重新计算；超过 32 个词项、任一词项超过 1 KiB、总查询词项字节超过 8 KiB 以及带 excluded 集合的统计路径不缓存。2Q 准入表有界，清表只丢历史。进程内准入与 in-flight 互斥锁对 poison 做恢复。
- **测量边界。** T10-6 是 Phase 1 之前的代码的五数据集实测，仍为单 bucket、单进程、顺序查询，不含并发写/维护；8.8M 数据集只跑 6 组配置（而非 11 组，小 L2 尺寸由三个较小数据集覆盖），且只测初始单 split 索引。Phase 1 多 split 实测见 §9.3。vector-only 干扰、高 churn 与多进程共享 L2 尚未测量。ES 与 ID-only 入口不是同等工作量，不能作为候选密集型负载的保证。T10-5 与旧 T10 表格早于严格 2Q、半预算、L1 单 entry 硬上限、uncached 旁路和 PK locator 稀疏回退。
- **ES 网关范围。** 缓存只覆盖检索与租约获取；`_search` 仍需支付 HTTP、候选回表与校验成本。PK locator 的稀疏 predicate 回退把 medium/large 表上的 ES 候选回表（`pk IN (...)`，由 DataFusion 执行）放回 regular scan 路径，避免 cache-on 反而拖慢这次回表。T10-6 测得该回退后的 ES 在所有可缓存配置上均提升，但收益仍小于 ID-only 入口；旧 T10 的 ES 数字早于该回退。缓存没有给网关增加 index-only 或跳过校验的快路径。
- **L2 淘汰算法。** L2 目前是共享 LRU + L1 级 2Q 准入。若 text/vector 热集竞争仍造成 QPS 抖动，下一步是对所有 namespace 一视同仁地升级扫描抗性策略（例如 S3-FIFO/TinyLFU 风格），而不是增加 per-kind 配额。

### 源码索引

| 领域 | 源码 |
|---|---|
| L1 共享缓存、commit 准入、单 entry 硬上限、L1 指标 | `rust/lakesoul-io/src/index/cache.rs` |
| text shard loader、L2 集成、2Q 填充、uncached 旁路、填充锁、L2/fill 指标 | `rust/lakesoul-io/src/text/search.rs` |
| 租约 provider trait | `rust/lakesoul-io/src/index/lease.rs` |
| 预留的 retrieval snapshot | `rust/lakesoul-io/src/index/snapshot.rs` |
| store scope 与 disk identity | `rust/lakesoul-io/src/cache/store_namespace.rs` |
| split bundle、keyed 缓存容器、CRC 与映射策略 | `rust/lakesoul-text/src/split.rs` |
| 共享 L2 LRU、清理/adopt、FNV 路径 hash | `rust/lakesoul-vector/src/index_disk.rs` |
| PK locator 共享 L2 namespace 与 predicate 稀疏回退 | `rust/lakesoul-io/src/pk_locator.rs` |
| L1 自适应预算与缓存环境变量解析 | `rust/lakesoul-vector/src/cache_config.rs` |
| store 身份注册与数据页缓存绕过 | `rust/lakesoul-io/src/object_store.rs` |
| SQL 执行器：批量解析与懒租约 | `rust/lakesoul-datafusion/src/datasource/file_format/text_search_exec.rs` |
| ES 网关：懒租约与传入的统计量 | `rust/lakesoul-es-gateway/src/search.rs` |
| Python/Daft 文本路径与 `CatalogTextLeaseProvider` | `python/src/reader.rs`、`python/src/index.rs` |
| 维护构建器 base open（不取租约、不写 L2） | `rust/lakesoul-io/src/text/builder.rs` |
| 按精确 commit 获取租约 | `rust/lakesoul-metadata/src/index_catalog.rs` |

## 下一步

- [概览](overview.md)
- [快速开始](quickstart.md)
- [API 参考](api.md)
- [架构与缓存](architecture.md)
- [配置](configuration.md)
- [索引管理](index-management.md)
- [性能基准](benchmarks.md)
