---
sidebar_position: 7
sidebar_label: DELETE 与 TRUNCATE
---

# DELETE 与 TRUNCATE

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`DELETE` 和 `TRUNCATE` 都通过发布新的 metadata 版本来生效，不会同步删除任何对象。旧的 commit 和文件仍然保留，因此固定在旧快照上的查询仍能读到删除前的关系；无用对象由 GC 在保留窗口之后清理。

## DELETE

```sql
DELETE FROM orders WHERE id = 42;
DELETE FROM events WHERE day = '2026-01-01';   -- 清空整个分区
DELETE FROM orders WHERE id = 42 RETURNING id, amount;
```

删除的表示方式取决于表类型：

| 表类型 | 删除表示 |
| --- | --- |
| 有主键的 CDC 表 | 写 tombstone 行：change column 置为 `'delete'` |
| 普通主键表，不带 `RETURNING` 且没有适用的行策略 | 重写受影响的分区，去掉命中的行 |
| 其他非 CDC 删除，谓词只涉及 range 分区列 | 为命中的分区发布空 snapshot |
| 其他非 CDC 删除，其他谓词 | 重写受影响的分区，去掉命中的行 |
| `appendOnly` 表 | `0A000` 拒绝 |
| 无主键的 CDC 表 | `0A000` 拒绝 |

非 CDC 的重写会读取当前 merge-on-read 关系，把存活行写成新文件，并用一个 `UpdateCommit` 替换受影响分区。成本取决于这些分区的大小，而不是删除行数。对于表中的“其他非 CDC 删除”，只涉及分区列的谓词（`day = ...`、`part IN (...)`）无需重写。

CDC tombstone 是可 rebase 的 merge commit：兼容的并发写会并入新 snapshot，而不是返回 `40001`；若中间出现 update/delete 重写仍会冲突。CDC `UPDATE` 走同一路径：一次提交内为旧键写 tombstone、再写新行版本。

`DELETE ... RETURNING` 返回被删除的行。结果在 metadata commit 之前收集，并受服务端结果行数/字节数限制。

开启 `--rbac` 时，`DELETE` 应用表的 `DELETE` 行策略；有 `WHERE` 或 `RETURNING` 时还会应用 `SELECT` 策略。谓词读取的列需要列级 `SELECT` 权限；`DELETE` 本身没有列级形式。见[行级安全与列级权限](row-level-security.md)。

### 边界

- `DELETE ... USING`、`ORDER BY`、`LIMIT` 和多表 DELETE 在 Phase 1 以 `0A000` 拒绝。
- 在没有适用行策略的普通主键表上，不带 `RETURNING` 的 `DELETE` 可以在显式事务块内执行。块内后续语句能看到删除结果，其他连接在 `COMMIT` 之后才能看到。其他非 CDC 重写在块内仍会被拒绝。CDC tombstone 也可以在事务块内暂存。
- 普通主键表的上述 `DELETE` 路径支持在谓词中使用 `IN`、非相关的 `NOT IN`、`EXISTS` 和 `NOT EXISTS` 子查询。`IN` 和 `NOT IN` 子查询必须是所在 `WHERE` 的顶层 `AND` 条件，嵌套在 `OR` 等表达式中时返回 `0A000`。相关的 `NOT IN` 也返回 `0A000`。不支持带子查询的量化比较：`> ALL (SELECT ...)` 返回 `0A000`，`= ANY (SELECT ...)` 在规划阶段以 `XX000` 失败，请改用 `IN`。
- 多语句 simple-query 消息中的 `DELETE` 遵循显式事务块的规则，并随整条消息一起提交或回滚；`TRUNCATE` 在其中会被拒绝。
- 目标不能是 foreign table、external-file table、订阅目标或 IVM 内部表。

## TRUNCATE

```sql
TRUNCATE TABLE orders;
TRUNCATE TABLE orders PARTITION (day = '2026-01-01');
TRUNCATE TABLE orders, order_items;            -- 一个 metadata 事务
TRUNCATE TABLE IF EXISTS staging;              -- 表不存在时成功
```

`TRUNCATE` 为每个选中的分区发布空 snapshot：分区版本 +1，原来的 commit 不再出现在 snapshot 中；历史 commit 和文件仍然可被 time travel 读取，并在保留窗口后由 GC 清理。

- `PARTITION (...)` 只接受 `column = value`，并且必须写全所有 range 分区列；这是 LakeSoul 扩展，不是 PostgreSQL 语法。
- 多表 TRUNCATE 在一个 metadata 事务中发布：要么全部清空，要么都不变。
- `ONLY`、`CASCADE`、`RESTART IDENTITY` 接受为 no-op（不发送 `NOTICE`）：LakeSoul 没有继承、外键或 sequence。
- 表不存在时返回 `42P01`，除非指定 `IF EXISTS`。
- 开启 `--rbac` 时，`TRUNCATE` 需要表级写权限；只有列级 grant 不够。行策略
  不作用于 `TRUNCATE`，与 PostgreSQL 一致。

`TRUNCATE` 在显式事务块内会被拒绝。

## Time travel、索引与 GC

- 这两个语句都不会立即删除旧文件。固定在旧快照上的查询仍能读到删除前的关系；clean 服务在保留窗口后清理没有被 snapshot/tag 固定的文件。
- 向量/文本检索会比较索引 shard 覆盖的文件与当前 active 文件集合。DELETE/TRUNCATE 改变了这个集合，因此过期 shard 会被拒绝，查询回退到 exact scan；默认 rerank 模式不会返回已删除行。
- 非 CDC DELETE 重写完成后，服务端会为新的文件重建待处理的向量/文本索引 shard。构建失败只记录日志并让检索走 exact fallback；数据已经发布。
