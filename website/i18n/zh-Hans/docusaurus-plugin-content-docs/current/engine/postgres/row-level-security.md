---
sidebar_position: 10
sidebar_label: 行级安全
---

# 行级安全与列级权限

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` 在[认证与权限](authentication.md)介绍的域隔离和表级 ACL 之上，
实现了 PostgreSQL 的行级安全（RLS）和列级权限。

- **行策略（row policy）** 决定一条语句能看到或写入哪些行。策略按表存储，
  多个策略按 `OR`（permissive）和 `AND`（restrictive）组合。
- **列级权限（column privilege）** 在用户已经能看到的表上，进一步限制其能对哪些列
  执行哪些命令。

表 ACL 和策略按 namespace、PostgreSQL schema 和表名共同定位。因此
`public.t` 与 `marts.t` 拥有独立的 GRANT、策略和 `information_schema` 行。

这两个功能都需要客户端身份，因此服务必须用 `--jwt-auth --rbac` 启动。没有
`--rbac` 时，`GRANT` / `REVOKE` 和 `CREATE POLICY` 会以 `0A000` 拒绝，所有可见表
保持完全可访问。存量表默认 RLS 关闭，也没有列级授权；在 owner 或空间管理员显式
开启 RLS 或授权列之前，行为不变。

## 权限模型概览

一条语句能做什么，由三层共同决定：

1. **表 ACL**：`ro`、`rw` 或无授权。它决定表是否可见、用户能否写表。见
   [表 ACL](authentication.md#表级-acl)。
2. **列级权限**：可选的列级授权，在表 ACL 之上收窄或补充某条命令能用的列。
3. **行策略**：对语句实际读到或写到的行做过滤和校验。

需要区分以下几类主体：

| 主体 | 表/列访问 | 行策略 |
| --- | --- | --- |
| 表 owner | 完整的表/列权限；可以执行 DDL | 不受约束，除非表设置了 `FORCE` |
| 空间管理员 | 可读写表所在 domain 的所有表；可以执行 DDL、管理授权 | 不受约束 |
| 全局 RLS bypass（`rolsuper`、`rolbypassrls` 或 `base_super_admin_role` 成员） | 只拥有表/列授权给它的权限 | 所有表都不受约束 |
| 域级 bypass（`ALTER USER ... BYPASSRLS`） | 只拥有表/列授权给它的权限 | 该 domain 的表不受约束 |
| 普通用户 | 只拥有表/列授权给它的权限 | 受策略约束 |

`FORCE ROW LEVEL SECURITY` 会让 owner 也受策略约束，但显式 bypass 仍然优先。
全局或域级 bypass 只跳过行策略：它不会授予表访问权限，也不会跳过列检查。写者仍
然需要表级 `rw`（或语句要求的列级授权）。

空间管理员可以为本域用户执行 `ALTER USER <user> BYPASSRLS` /
`NOBYPASSRLS`，授予或回收域级 bypass。全局 bypass 来自真实 PostgreSQL role 的
`rolsuper` / `rolbypassrls`，或 `base_super_admin_role` 成员关系，由集群管理员在
集群层管理。`SET ROLE` / `RESET ROLE` 会切换 effective user，bypass 按 effective
role 的属性判断。

`NOINHERIT`、`CONNECTION LIMIT` 和 per-role `rolconfig` 仍只出现在 `pg_roles`
中，尚未强制执行。

## 快速开始

以表 owner 身份，在 `--rbac` 连接中执行：

```sql
CREATE TABLE documents (
  id bigint NOT NULL PRIMARY KEY,
  tenant text NOT NULL,
  owner text NOT NULL,
  archived boolean NOT NULL,
  body text
);

ALTER TABLE documents ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_rows ON documents
  FOR ALL USING (tenant = 'team_a')
  WITH CHECK (tenant = 'team_a');

CREATE POLICY no_archived ON documents
  AS RESTRICTIVE FOR SELECT
  USING (archived = false);

-- bob 可以读主键、tenant 和策略用到的列，可以更新 tenant，其他列不可读写。
GRANT SELECT (id, tenant, archived), UPDATE (tenant) ON documents TO bob;
```

以 `bob` 身份：

```sql
SELECT id, tenant FROM documents;   -- 允许，并按策略过滤
SELECT body FROM documents;         -- 42501，列 "body"
UPDATE documents SET tenant = 'team_a' WHERE id = 1;  -- 允许
INSERT INTO documents (id, tenant) VALUES (2, 'team_a'); -- 42501，INSERT 需要列级授权
```

下面分别说明策略模型、各语句的检查、列级授权、catalog 行为和直连边界。

## 行级安全

### 开启与强制

```sql
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE documents FORCE ROW LEVEL SECURITY;
ALTER TABLE documents NO FORCE ROW LEVEL SECURITY;
ALTER TABLE documents DISABLE ROW LEVEL SECURITY;
```

只有表 owner 或表所在域的空间管理员可以执行这些语句。语句立即提交，并且与其他
DDL 一样不能在显式事务块内执行。

`FORCE` 让 owner 也受策略约束；空间管理员以及显式的全局/域级 bypass 仍然跳过
策略，见[权限模型概览](#权限模型概览)。

### 策略

```sql
CREATE POLICY tenant_rows ON documents
  FOR ALL
  TO alice, "team_b.bob"
  USING (tenant = 'team_a')
  WITH CHECK (tenant = 'team_a');

CREATE POLICY own_rows ON documents
  FOR SELECT
  USING (owner = current_user);

CREATE POLICY no_archived ON documents
  AS RESTRICTIVE
  FOR SELECT
  USING (archived = false);
```

接受的语法与 PostgreSQL 一致：

```text
CREATE POLICY name ON table
  [ AS PERMISSIVE | AS RESTRICTIVE ]
  [ FOR ALL | SELECT | INSERT | UPDATE | DELETE ]
  [ TO role [, ...] ]
  [ USING ( expression ) ]
  [ WITH CHECK ( expression ) ]
```

- 默认是 `PERMISSIVE` 和 `FOR ALL`。
- `TO` 接受表所在域的用户名、跨域时用带引号的 `"domain.user"` 标识符，以及
  `PUBLIC`。默认 `TO PUBLIC` 表示所有能看到该表的用户。
- `ALTER POLICY name ON table [RENAME TO ...] [TO ...] [USING (...)]
  [WITH CHECK (...)]` 和 `DROP POLICY [IF EXISTS] name ON table` 的行为相同。
  策略 DDL 需要 `--rbac`，且不能在事务块内执行。

策略求值遵循 PostgreSQL：

| 规则 | 效果 |
| --- | --- |
| 至少有一条匹配的 permissive 策略 | 行必须满足所有 permissive 策略的 `OR` |
| 没有匹配的 permissive 策略 | 所有行都不通过，表拒绝该命令的全部行 |
| restrictive 策略 | 在 permissive 结果之上追加 `AND` 条件 |
| 省略 `WITH CHECK` | 回退到 `USING`；两者都省略时为 `true` |

### 各语句的检查

| 语句 | 读取行的 `USING` 策略 | 校验新行的 `WITH CHECK` 策略 |
| --- | --- | --- |
| `SELECT` | `SELECT` + `ALL` | — |
| `INSERT` / `COPY ... FROM` | — | `INSERT` + `ALL` |
| `UPDATE` | `UPDATE` + `ALL`；语句读取目标表时（`WHERE`、`RETURNING`，或读取旧行的赋值）还应用 `SELECT` | `UPDATE` + `ALL` |
| `DELETE` | `DELETE` + `ALL`；有 `WHERE` 或 `RETURNING` 时还应用 `SELECT` | — |

普通表上支持 `INSERT ... ON CONFLICT DO UPDATE`：待插入行经过 `INSERT` 的
`WITH CHECK`，匹配行经过 `UPDATE` 的 `USING` 和 `WITH CHECK`；任一不满足返回
`42501`。`DO NOTHING` 也支持：不需要 `SELECT` 或 `UPDATE` 策略，待插入的行仍然
要经过 `INSERT` 的 `WITH CHECK`，冲突行会被跳过。`DO NOTHING ... RETURNING`
只返回实际插入的行。

CDC 表不同：`ON CONFLICT DO UPDATE` 只接受一种 SQL 形态——`INSERT` 提供整行所有
列，`SET` 把每个非主键列都写成同名的 `EXCLUDED` 值。这个整行形态不读取旧行，因此
planner 无法评估 `UPDATE` 的 `USING` 策略，也无法用旧行和合并后的新行做
`WITH CHECK`。所以它是受信任写者的操作：只有表 owner、空间管理员，或具有全局/域级
RLS bypass 的用户可以使用；受 RLS 约束且具有表级写权限的普通写者会收到 `0A000`，
只有列级授权的写者会更早收到 `42501`。`DO NOTHING` 仍然允许；CDC 表上不支持
`DO NOTHING ... RETURNING`。使用 custom merge operator 的表
遵循同样的整行规则，包括 `DO NOTHING ... RETURNING` 的限制。CDC 表上的普通写者如果
需要修改已有行，可以用 `UPDATE` 处理这些行、用 `INSERT ... ON CONFLICT DO NOTHING`
处理新 key，并接受两条语句之间的竞态。

`INSERT ... RETURNING` 和 `UPDATE ... RETURNING` 允许：写操作仍由命令策略约束，
返回行再经过 `SELECT` 策略过滤，并且每个返回列都需要 `SELECT` 授权。
`DELETE ... RETURNING` 同样经过 `SELECT` 策略。

:::caution[主键冲突可能暴露隐藏行的存在]

主键检查也会考虑写入者因 `SELECT` 策略而看不到的行。如果新行通过了 `INSERT`
检查，却与隐藏行的主键冲突，普通 `INSERT` 会返回 `23505`（主键重复）。即使用
`ON CONFLICT DO NOTHING`，写入者也可能从受影响的行数推断出主键已存在，
尽管无法读取冲突行。

如果 ID 只需在租户内唯一，可使用 `(tenant_id, id)` 这样的复合主键，并通过
`INSERT` 和 `UPDATE` 策略的 `WITH CHECK` 将写入限制在写入者所属的租户内。
这样不同租户使用相同的 ID 就不会发生主键冲突。

:::

### 策略表达式

策略表达式是作用于本表列和函数的布尔 SQL 表达式：

```sql
USING (tenant = current_setting('lakesoul.current_domain'))
USING (owner = current_user AND deleted_at IS NULL)
```

可以使用 `current_user` / `session_user` 和
`current_setting('lakesoul.current_domain')`。表达式按连接的当前身份求值，而不是按
表 owner 求值。

第一版只接受标量表达式。创建或修改策略时，以下内容会被拒绝：

- 子查询（`EXISTS`、`IN (SELECT ...)`、标量子查询）
- 聚合、窗口函数和 grouping sets
- 集合返回函数和 lambda
- volatile 函数
- 参数和引用其他表

### `row_security`

支持 PostgreSQL 的会话级 GUC：

```sql
SET row_security = on;
SET row_security = off;
RESET row_security;
```

- `on`（默认）正常求值策略。
- 只有当前语句不会应用任何策略时，`off` 才被允许，例如调用者是表 owner 且表没有
  `FORCE`，或调用者具有全局/域级 RLS bypass。如果确实有策略要应用，语句会以
  `42501` 拒绝，而不是悄悄返回未过滤的行，与 PostgreSQL 一致。
- 不接受 `force`；`FORCE` 是表属性。
- `SET LOCAL row_security` 在事务块结束时失效；块内的普通 `SET row_security` 会被
  `ROLLBACK` 撤销。

`row_security` 只控制 RLS；表级和列级权限始终执行。

### 计划与 ACL 刷新

策略属于连接的 5 秒 ACL 视图。其他连接创建、修改或删除策略后，本连接上的 prepared
statement 会在执行前重新 plan；旧计划不能继续返回新策略已经隐藏的行。执行策略变更
的连接立即生效。

视图计划会在连接的 ACL 版本变化时重建。因此视图首次加载后再开启 RLS 或修改策略，
下一条语句就会生效；长连接不会继续使用旧谓词。

## 列级权限

列级授权叠加在表级 `ro` / `rw` 授权之上：

```sql
GRANT SELECT (id, tenant), UPDATE (tenant) ON documents TO bob;
REVOKE UPDATE (tenant) ON documents FROM bob;

GRANT INSERT (id, tenant, body) ON documents TO alice;
```

接受 `GRANT SELECT (column)`、`GRANT INSERT (column)` 和
`GRANT UPDATE (column)`；PostgreSQL 中 `DELETE` 和 `TRUNCATE` 没有列级形式，
带列清单时会被拒绝。每个列授权可以带 `WITH GRANT OPTION`，使持有者可以转授该列
权限。`GRANTED BY`、`AS GRANTOR` 和 `CURRENT GRANTS` 会被拒绝。

某列某命令的最终权限为：

| 表级授权 | 列级授权 | 生效结果 |
| --- | --- | --- |
| `rw` | — | 所有列、所有命令 |
| `ro` | — | 所有列的 `SELECT` |
| `ro` + 显式列授权 | 指定列 | 表级默认权限，加上指定列对应命令的权限 |
| 无表级授权 | `SELECT (a)`、`INSERT (b)` 等 | 只有指定列和命令 |

同域用户对其他用户的表有隐式 `ro`。显式列授权，或带列的域级
`GRANT ... TO PUBLIC`，会**替换**这个隐式默认值：执行
`GRANT SELECT (body) ON documents TO PUBLIC` 后，同域用户只能读 `body`，除非他们
另外持有表级授权。

权限检查基于语句实际引用的列：

| 语句 | 检查的列 |
| --- | --- |
| `SELECT` | 投影、`WHERE`、`JOIN`、`ORDER BY`、`GROUP BY`——scan 读取的每一列。`SELECT count(*)` 只需要某种读权限 |
| `UPDATE` | 赋值列需要 `UPDATE`；`WHERE`、`RETURNING` 或赋值表达式读取的列需要 `SELECT` |
| `INSERT` / `COPY ... FROM` | 目标列需要 `INSERT` |
| `DELETE` | `WHERE` / `RETURNING` 读取的列需要 `SELECT`；没有列级 `DELETE` |
| `TRUNCATE` | 表级 `rw`；只有列级授权不够 |

冲突感知的 `INSERT ... ON CONFLICT DO UPDATE` 路径目前要求表级 `rw`；只有列级
授权的写者会收到 `42501`，不能做部分列 upsert。普通 `INSERT` 和 `UPDATE` 仍按
上面的列检查执行。

列权限不足时返回 `42501`，并带上列名：

```text
ERROR:  permission denied for table documents (column "body")
```

`INSERT ... RETURNING` 和 `UPDATE ... RETURNING` 要求每个返回列都有 `SELECT`
授权。`RETURNING *` 需要所有列，`RETURNING id` 只需要 `id`；缺列返回 `42501`。
返回行随后再经过 `SELECT` 策略过滤，因此用户看不到的行会被写入但不会返回。

## Catalog 兼容

连接的 catalog 反映它自己的 ACL 视图：

| 对象 | 支持情况 |
| --- | --- |
| `pg_class.relrowsecurity` / `relforcerowsecurity` | 返回该表当前的 RLS 标志 |
| `pg_class.relacl` | 所有显式表级授权，以及没有显式行时当前用户的隐式条目，形如 `aclitem[]` 文本 |
| `pg_attribute.attacl` | 每列的显式列授权；没有列授权时为 NULL |
| `pg_policy` | 每条策略一行：`polname`、`polrelid`（`pg_class` 的 OID）、`polcmd`、`polpermissive`、`polroles`（`oid[]`）、`polqual`、`polwithcheck` |
| `pg_policies` | 文本视图（`schemaname`、`tablename`、`policyname`、`permissive`、`roles`（`name[]`）、`cmd`、`qual`、`with_check`） |
| `pg_get_expr(polqual, polrelid)` | 返回保存的策略文本 |
| `has_table_privilege` / `has_any_column_privilege` / `has_column_privilege` | 按当前会话的表级和列级授权求值 |
| `information_schema.table_privileges` | 当前用户持有的每个表级权限一行 |
| `information_schema.column_privileges` | 当前用户持有的每个列级权限一行 |
| `information_schema.role_table_grants` / `role_column_grants` | 与 `table_privileges` / `column_privileges` 相同的行 |
| `information_schema.applicable_roles` | 当前用户的直接 PostgreSQL 成员关系 |
| `information_schema.enabled_roles` | 当前 role 及其继承的 role |

`pg_class` 的 ACL/RLS 行和 `pg_policy.polrelid` 按 `(nspname, relname)` 匹配：
`public.t` 与 `marts.t` 即使同名也不会共享 ACL/RLS 状态。

`psql \d <table>` 会显示策略：

```text
Table "public.documents"
 Column |  Type  | Collation | Nullable | Default
--------+--------+-----------+----------+---------
 id     | bigint |           | not null |
 tenant | text   |           |          |
 body   | text   |           |          |
Policies:
    POLICY "tenant_rows" FOR ALL
      USING (tenant = 'team_a')
      WITH CHECK (tenant = 'team_a')
```

`information_schema.column_privileges` 会把表级授权展开到关系的每一列，并列出显式
列授权；`information_schema.table_privileges` 只列 table 级授权。本实现中 `grantee`
是当前会话用户，`grantor` 是建表者（未知时用当前用户），有效授权带
`WITH GRANT OPTION` 时 `is_grantable` 为 `YES`（owner 和空间管理员始终持有该选项）。
这些虚拟表不会出现在 `information_schema.tables` 的列表中。

`has_*_privilege` 函数只对当前会话用户作答；显式传入其他用户返回 `false`。
`has_schema_privilege` 的 `USAGE` 要求 namespace 可读，`CREATE` 来自 schema
创建者、所属 domain 管理员或显式 `GRANT CREATE ON SCHEMA`（schema 存在显式
授权后，`USAGE` 同样来自显式行，并以 namespace 权限为上限）；
`has_database_privilege` 的 `CONNECT` / `TEMP` 要求 namespace 可读，
`CREATE` 要求 namespace 可写，反映显式 `GRANT`/`REVOKE ON DATABASE` 的
namespace ACL 或同域默认权限。可以使用
`has_schema_privilege(schema, 'USAGE'|'CREATE')` 检查当前用户对 schema 的访问权限。

`psql \dp` 读取 `pg_class.relacl`，显示所有显式表级授权；没有适用显式行时
回退到当前用户的隐式条目。例如 `{bob=r/alice}`；grant option 会在权限字母后
显示星号，例如 `{bob=r*/alice}`。`pg_attribute.attacl` 包含显式列授权，但
psql 的 Column privileges 列仍被兼容改写抑制，需要直接查询
`pg_attribute.attacl`；`\dp` 的 Policies 列同样被抑制，请使用 `pg_policy` 或
`\d`。

`pg_policy.polroles` 是 `oid[]`（`PUBLIC` 为 OID 0）；没有 PostgreSQL role 的
策略目标（仅 JWT 用户）使用稳定的合成负 OID。`pg_policies.roles` 以
`name[]` 返回目标名。

## 直连文件访问

RLS 和列过滤由 SQL 引擎执行。直接用 Spark、Flink、Python 或普通 S3 客户端读取表的
Parquet 文件会绕过这两层控制。使用这些功能的部署必须：

- 让对象存储流量经过 LakeSoul S3 proxy。它会拒绝直接访问受 RLS 约束或只有列级授权
  的表，返回 `PERMISSION_DENIED`，提示客户端走 SQL 网关。
- proxy 还会检查 `CopyObject` 的 source 是否有读权限；List 请求必须位于调用者能读的
  表目录下，或位于租户自己的 scratch/checkpoint/files 前缀下；bucket 根或 namespace
  根目录的 List 会被拒绝。
- 路径检查比较对象 key 而不是 URL 字面量，因此 `s3://`、`s3a://`、`file:///`
  指向同一对象时会命中同一条表 ACL；尾斜杠或分区子目录也不能绕过检查。
- owner（未 `FORCE` 时）和空间管理员仍然可以直连读取文件，**但前提是他们在表所在的
  domain 中操作**。跨域 owner 或空间管理员只是普通的被授权读者，仍然受 RLS 约束。
  全局 RLS bypass 在所有 domain 生效；域级 bypass 只在该 domain 生效。只有列级授权
  的用户即使有 bypass，也仍然不能直连。

如果 bucket 前没有 S3 proxy，持有对象存储凭据的用户可以读到受限表的全部行和列。
通过 external file foreign table 访问 S3 时，创建和解析阶段都会检查同一规则；表根
目录、其下的分区目录，以及包含该表的父目录都会被拒绝。

## 限制

- RLS 和列级权限需要 `--rbac`。catalog 视图（`pg_policy`、`pg_policies`、
  `information_schema.table_privileges`、`information_schema.column_privileges`）
  也只在该模式下安装；未开启时这些关系不存在（`pg_policy` 是 stock 空表），
  `relacl` 恒为 NULL。
- 策略 DDL 和列级授权只适用于 LakeSoul 表。foreign table 和视图仍遵循
  federation / 表 owner 规则，不能在这里配置策略或列级授权。
- 一条 `ALTER TABLE` 中不能把 `ENABLE ROW LEVEL SECURITY` 与其他 ALTER 动作混用。
- `lakesoul_vector_search_batch` 和
  `lakesoul_vector_search_batch_from_table` 要求表级 `SELECT`；受 RLS 约束的表
  返回 `0A000`，因为它们的物理索引 scan 无法应用行策略；bypass RLS 且有表级
  `SELECT` 的调用者可以使用。只有列级授权时仍返回 `42501`。普通的
  `ORDER BY vector_distance(...)` 路径仍走行/列检查。
- 策略表达式不能包含子查询、聚合、窗口函数、集合返回函数或 volatile 函数。
- 不接受 `row_security = force`；请使用 `ALTER TABLE ... FORCE ROW LEVEL SECURITY`。
- Flight SQL 尚未应用这些规则；pg-wire 是唯一强制执行规则的 SQL 入口。对象存储仍需
  由 S3 proxy 保护。

## 下一步

- [认证与权限](authentication.md)
- [工作空间与 RBAC](../../operations/workspace-and-rbac.md)
- [兼容性](compatibility.md)
