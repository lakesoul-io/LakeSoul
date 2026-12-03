---
sidebar_position: 5
---

# 外部表作为维表

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

外部表（ADBC 端点或 `external_file_wrapper` 的 S3 前缀）可以作为维表参与增量
视图。事实侧仍是普通的 keyed LakeSoul 表，维表在刷新时读取。

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

外部表只能作为 **`LEFT JOIN` 的右侧**，不能是视图的唯一来源、derived step 的来源、
连接左侧、inner/right/full join，也不能作为 Tier-2 fallback 的来源。其他形态会直接
报错，而不会注册成一个无法刷新的视图。

## 语义

外部表没有 LakeSoul snapshot、分区版本或 changelog，因此视图遵循 processing-time
lookup 语义：

- 视图只在 keyed 的 LakeSoul 源发生变化时刷新；每次刷新按受影响的 join key 读取
  外部表**当前**的内容；
- 外部表自身的变化不会触发刷新，也不会撤回或更新已有结果——只有之后被刷新到的事实行
  才能看到新值；
- rebuild 会用当前外部内容重新校准所有行。视图定义就是这条语句，因此语句变化（或新建
  视图）会自动 rebuild；其他情况可以 drop 后重建视图来强制校准。

刷新按 join key 做一次过滤扫描；事实侧大批量变化时会退回全量读取外部表。请让远端
对 join key 建索引（external file 则使用有序/分区列），以保持 lookup 的成本可控。

## 目标表键

如果外部表声明了 `OPTIONS (primary_key 'id')`，且 join key 恰好等于该 key，视图输出
只按事实行键控：

```sql
CREATE FOREIGN TABLE remote_customers (
  id      bigint,
  segment text
)
SERVER app_source
OPTIONS (
  schema_name 'public',
  table_name  'customers',
  primary_key 'id'
);
```

目标表包含视图的列和事实主键即可。

如果没有声明 key（外部表没有 `primary_key`，或 join 列不唯一），一条事实行可能匹配
多行外部数据，视图会物化一个逐匹配的行身份列 `__ivm_ext_id`，目标表主键必须包含它：

```sql
CREATE TABLE enriched_orders (
  customer_id bigint NOT NULL,
  amount      numeric(20,4),
  segment     text,
  "__ivm_ext_id" text NOT NULL,
  "rowKinds"  text NOT NULL,
  "__ivm_epoch" bigint NOT NULL,
  PRIMARY KEY (customer_id, "__ivm_ext_id")
);
```

目标表不匹配时，报错会给出准确的列清单和主键。对 `external_file_wrapper` 来说，
`primary_key` 只是读侧的唯一性声明，不改变 listing 选项。

## 凭据与身份

视图定义只保存外部表所在的 database、本地名、声明的 schema 和非敏感标识，从不保存
凭据。后台刷新没有连接用户，因此会用外部表定义者的权限重新打开（定义者没有 mapping
时使用 `PUBLIC` mapping）。这是 definer-rights 语义：只给外部 server 授予视图数据
所需的最小权限。`--no-federation` 时外部表无法解析，增量视图刷新会失败。

在 `--rbac` 下，定义语句首先必须像普通查询一样，按连接的 domain 和 ACL 规则看到
外部表。之后的刷新使用定义者的 server 访问权限；撤销该权限后，后续刷新会失败。
外部表没有行级安全策略。

## 权限

外部表增量视图与其他增量视图遵循相同的权限规则，见[权限](consistency-and-limits.md#rbac-下的权限)。
外部表本身由定义者解析，而不是由执行维护语句的连接解析。

## 限制

- 只支持 `LEFT JOIN` 的维表侧。inner/right/full 外部 join、derived step 中的外部源
  以及 chain 中的外部源都不支持。
- 外部表不被监听：它的变化不会触发刷新，也不会自行撤回已有行。
- 外部表没有行级安全；策略只适用于 LakeSoul 表。

## 下一步

- [支持的查询](supported-queries.md)
- [一致性与限制](consistency-and-limits.md)
