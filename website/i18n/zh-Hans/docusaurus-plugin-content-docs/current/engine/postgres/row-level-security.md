---
sidebar_position: 10
sidebar_label: 行级安全
---

# 行级安全与列级权限

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`postgres-lakesoul` 在[认证与权限](authentication.md)介绍的域隔离和表级 ACL 之上，
实现了 PostgreSQL 的行级安全（RLS）和列级权限。

- **行策略（row policy）** 决定一条语句能看到或写入哪些行。策略按表存储，
  多个策略按 `OR`（permissive）和 `AND`（restrictive）组合。
- **列级权限（column privilege）** 在用户已经能看到的表上，进一步限制其能对哪些列
  执行哪些命令。

表 ACL 和策略按 namespace、PostgreSQL schema 和表名共同定位。因此
`public.t` 与 `marts.t` 拥有独立的 GRANT、策略和 `information_schema` 行。

这两个功能都需要客户端身份，因此服务必须用 `--jwt-auth --rbac` 启动。没有
`--rbac` 时，`GRANT` / `REVOKE` 和 `CREATE POLICY` 会以 `0A000` 拒绝，所有可见表
保持完全可访问。

## 前提

1. 用 `--rbac` 启动服务；见[认证与权限](authentication.md)。
2. 执行增加 `table_rls`、`row_policy`、`table_column_acl` 的 metadata 迁移
   （`script/meta_init.sql`；已有 4.x 数据库使用
   `script/metadata-migrations/V4000001__release_4_1_0.sql`）。
3. 重新执行 `script/meta_rbac_init.sql`，安装 metadata 侧的策略和直连访问辅助函数。

存量表默认 RLS 关闭，也没有列级授权；在 owner 或空间管理员显式开启 RLS 或授权列
之前，行为不变。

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

| 主体 | 是否受策略约束 |
| --- | --- |
| 表 owner | 否，除非表设置了 `FORCE` |
| 空间管理员 | 永远不受约束，相当于超级用户 |
| 全局 RLS bypass（`rolsuper`、`rolbypassrls`、`base_super_admin_role` 成员） | 永远不受约束 |
| 域级 bypass（`ALTER USER ... BYPASSRLS`） | 该 domain 的表不受约束 |
| 其他能看到该表的用户 | 是 |

`FORCE` 让 owner 也受策略约束；空间管理员、全局 bypass 和域级 bypass 仍然绕过。
`BYPASSRLS` 只跳过行策略，表/列权限仍然生效。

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

受 RLS 约束的表上支持 `INSERT ... ON CONFLICT DO UPDATE`：待插入行经过
`INSERT` 的 `WITH CHECK`，匹配行经过 `UPDATE` 的 `USING` 和 `WITH CHECK`；
任一不满足返回 `42501`。CDC / custom-merge 表的 legacy 全行形式仍拒绝。
`DO NOTHING` 允许：不需要 `SELECT` 或 `UPDATE` 策略，待插入的行仍然要经过
`INSERT` 的 `WITH CHECK`，冲突行会被跳过。`INSERT ... RETURNING` 和
`UPDATE ... RETURNING` 允许：写操作仍由命令策略约束，返回行再经过 `SELECT`
策略过滤，并且每个返回列都需要 `SELECT` 授权。`DELETE ... RETURNING` 同样
经过 `SELECT` 策略。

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
- 不接受 `force`；`FORCE` 是表属性。`SET LOCAL row_security` 会被拒绝；请使用
  `SET row_security`。

`row_security` 只控制 RLS；表级和列级权限始终执行。

### 计划与 ACL 刷新

策略属于连接的 5 秒 ACL 视图。其他连接创建、修改或删除策略后，本连接上的 prepared
statement 会在执行前重新 plan；旧计划不能继续返回新策略已经隐藏的行。执行策略变更
的连接立即生效。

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

`psql \dp` 读取 `pg_class.relacl`，显示所有显式表级授权；没有适用显式行时
回退到当前用户的隐式条目。例如 `{bob=r/alice}`；grant option 会在权限字母后
显示星号，例如 `{bob=r*/alice}`。`pg_attribute.attacl` 包含显式列授权，但
psql 的 Column privileges 列仍被兼容改写抑制，需要直接查询
`pg_attribute.attacl`。

`pg_policy.polroles` 是 `oid[]`（`PUBLIC` 为 OID 0）；没有 PostgreSQL role 的
策略目标（仅 JWT 用户）使用稳定的合成负 OID。`pg_policies.roles` 以
`name[]` 返回目标名。

## Metadata 表

直接连接 metadata 数据库的客户端同样受表 ACL 约束：`table_snapshot`、
`snapshot_commit`、`table_snapshot_tag`、`index_shard`、`index_commit`、
`index_lease`、`index_read_lease` 和 `index_drop` 只在
`lakesoul_table_privilege` 返回 `ro` 或 `rw` 时可见，写入要求 `rw`；读者仍可
获取和释放 index read lease。PostgreSQL 前端对象 `pg.views` 和 `pg.schemas`
按 namespace 权限过滤，直连客户端只能看到自己有读权限的 namespace 下的视图和
schema。pg-wire 服务以 metadata 表 owner 连接，不受这些策略限制。压缩清理队列
（`discard_compressed_file_info`）也按路径所属表过滤：只有能读该表的人能看到队列行，
只有能写该表的人才能把文件加入队列，且文件必须位于该表目录下。授权目录本身也不是
跨域可枚举的：`table_acl` / `namespace_acl` 只显示调用者能看到的表和 namespace，
`domain_admin` 只显示调用者自己的域和 public 域。service-only schema 也在覆盖范围内：
federation server 和 foreign table 按 domain 过滤（public 对象所有人可读），user
mapping 只对本人或空间管理员可见，detached job 只对提交者和该 domain 的空间管理员
可见，IVM 内部表要求对物化视图目标表有写权限，订阅则要求调用者能写它的全部目标表。

路径检查比较的是对象 key，而不是 URL 字面量，因此 `s3://`、`s3a://`、`file:///`
指向同一对象时会命中同一条表 ACL；尾斜杠或分区子目录也不能绕过检查。

## 直连文件访问

RLS 和列过滤由 SQL 引擎执行。直接用 Spark、Flink、Python 或普通 S3 客户端读取表的
Parquet 文件会绕过这两层控制。使用这些功能的部署必须：

- 让对象存储流量经过 LakeSoul S3 proxy。它会拒绝直接访问受 RLS 约束或只有列级授权
  的表，返回 `PERMISSION_DENIED`，提示客户端走 SQL 网关。
- proxy 还会检查 `CopyObject` 的 source 是否有读权限；List 请求必须位于调用者能读的
  表目录下，或位于租户自己的 scratch/checkpoint/files 前缀下；bucket 根或 namespace
  根目录的 List 会被拒绝。
- owner（未 `FORCE` 时）和空间管理员仍然可以直连读取文件，**但前提是他们在表所在的
  domain 中操作**。跨域 owner 或空间管理员只是普通的被授权读者，仍然受 RLS 约束。

如果 bucket 前没有 S3 proxy，持有对象存储凭据的用户可以读到受限表的全部行和列。
通过 external file foreign table 访问 S3 时，创建和解析阶段都会检查同一规则；表根
目录、其下的分区目录，以及包含该表的父目录都会被拒绝。

视图计划会在连接的 ACL 版本变化时重建。因此视图首次加载后再开启 RLS 或修改策略，
下一条语句就会生效；长连接不会继续使用旧谓词。
只有视图的创建者或视图所在域的空间管理员可以替换、删除或重命名视图。
`ALTER TABLE ... OWNER TO` 可以把表或视图转给同域的其他启用用户；当前 owner 或
空间管理员可以执行转交。

## 限制

- RLS 和列级权限需要 `--rbac`。catalog 视图（`pg_policy`、`pg_policies`、
  `information_schema.table_privileges`、`information_schema.column_privileges`）
  也只在该模式下安装；未开启时这些关系不存在（`pg_policy` 是 stock 空表），
  `relacl` 恒为 NULL。
- 策略 DDL 和列级授权只适用于 LakeSoul 表。foreign table 和视图仍遵循
  federation / 表 owner 规则，不能在这里配置策略或列级授权。
- 只有视图的创建者或视图所在域的空间管理员可以替换、删除或重命名视图；同域的
  普通读者不能接管其他用户的视图。
- `CREATE SCHEMA` 会在 `pg.schemas` 记录创建者与 domain。`DROP SCHEMA` 要求
  namespace 写权限以及 schema 归属（或所属 domain 管理员）；在自定义 schema 中
  创建对象也要求同样的归属。`public` 继续沿用 namespace 写权限。
- `--rbac` 下 `CREATE DATABASE` 要求 effective role 具备 `CREATEDB` 或
  superuser，或为 token domain 的空间管理员；namespace 的 `ro/rw` 授权不覆盖
  建库。非 `--rbac` 会话保持原行为。
- 一条 `ALTER TABLE` 中不能把 `ENABLE ROW LEVEL SECURITY` 与其他 ALTER 动作混用。
- 受 RLS 约束的表上支持 `INSERT ... RETURNING` 和 `UPDATE ... RETURNING`：
  返回行经过 `SELECT` 策略过滤，每个返回列都需要 `SELECT`。通过写策略但不满足
  `SELECT` 策略的行会被写入，但不会返回。
- `INSERT ... ON CONFLICT DO UPDATE` 会应用 INSERT 的 `WITH CHECK` 和 UPDATE 的
  `USING` / `WITH CHECK`；匹配行不满足时返回 `42501`。`DO NOTHING` 支持。
  CDC / custom-merge 表的 legacy 全行 upsert 在 RLS 下仍拒绝。
- `lakesoul_vector_search_batch` 和
  `lakesoul_vector_search_batch_from_table` 要求表级 `SELECT`；受 RLS 约束的表
  返回 `0A000`，因为它们的物理索引 scan 无法应用行策略；bypass RLS 且有表级
  `SELECT` 的调用者可以使用。只有列级授权时仍返回 `42501`。普通的 `ORDER BY vector_distance(...)` 路径仍走行/列检查。
- 策略表达式不能包含子查询、聚合、窗口函数、集合返回函数或 volatile 函数。
- 不接受 `row_security = force`；请使用 `ALTER TABLE ... FORCE ROW LEVEL SECURITY`。
- 角色成员关系通过 `pg_roles` / `pg_auth_members` 暴露（带真实 PostgreSQL OID 和
  `\du` 的 `memberof`），域管理员可以授予/回收本域的成员角色。对非登录 role 的
  表、列或策略授权会通过 `pg_has_role` 作用于其成员。`SET ROLE` / `RESET ROLE`
  会切换 `current_user`，影响 ACL、策略和 catalog 检查；`session_user` 仍是 token
  用户，token 的 domain 集合也保持不变。`SET LOCAL ROLE` 和事务块内的 `SET ROLE`
  会被拒绝。
- `ALTER USER ... NOLOGIN|LOGIN` 通过 `domain_user.disabled` 在调用者的域内
  禁用/恢复用户；新连接在 5 秒目录缓存内被拒绝，已建立的连接不会断开。
  `ALTER USER ... BYPASSRLS|NOBYPASSRLS` 在调用者的域内授予/回收域级 RLS
  bypass，并将 `bypass_rls_by` / `bypass_rls_at` 记录到 `domain_user`。
  `DROP USER` 返回 `0A000`；pg-wire 不处理 `PASSWORD` 和 `VALID UNTIL`。真实
  PostgreSQL role 的 `NOLOGIN` / `VALID UNTIL` 在新建 `--rbac` 连接时检查。
- RLS bypass 按 effective user 判定。全局 bypass 对所有表生效：真实
  PostgreSQL role 的 `rolsuper` / `rolbypassrls`，或 `base_super_admin_role`
  成员（`meta_rbac_init.sql` 以 `BYPASSRLS` 创建）。域级 bypass 只对该 domain
  中的表生效。Bypass 同时跳过读和写的行策略（包括 `FORCE ROW LEVEL
  SECURITY`），但不绕过表/列权限；只有列级授权的直连仍然 fail-closed。
  `SET ROLE` 按 effective role 的属性判断。域级 flag 不会出现在
  `pg_roles.rolbypassrls` 中；需要由 metadata 管理员查看 `domain_user`
  （及其审计列）。`NOINHERIT`、`CONNECTION LIMIT` 和 `rolconfig` 仍只出现在
  `pg_roles` 中，尚未强制执行。
- `information_schema.role_table_grants` 和 `role_column_grants` 镜像当前用户的
  表/列权限；`applicable_roles` 列出直接成员关系，`enabled_roles` 列出当前 role
  及其继承的 role。这些权限视图是虚拟表，不会出现在
  `information_schema.tables` 的列表中。
- `has_table_privilege`、`has_any_column_privilege` 和
  `has_column_privilege` 只对当前会话用户作答；显式传入其他用户返回 `false`。
  `has_schema_privilege` 按 schema 归属判断：`USAGE` 要求 namespace 可读，
  `CREATE` 要求 schema 的创建者或所属 domain 管理员（`public` 则沿用
  namespace 写权限）。显式 `GRANT ON SCHEMA` 未建模。
  `has_database_privilege` 按 namespace ACL 判断：`CONNECT` / `TEMP` 要求
  namespace 可读，`CREATE` 要求 namespace 可写；显式传入其他用户返回 `false`。
- `psql \dp` 仍抑制 Column privileges 和 Policies 两列，但可以直接查询
  `pg_attribute.attacl` 和 `pg_policy`。没有 PostgreSQL role 的策略目标在
  `polroles` 中表示为合成负 OID。
- Flight SQL 尚未应用这些规则；pg-wire 是唯一强制执行规则的 SQL 入口。对象存储仍需
  由 S3 proxy 保护。

## 示例

```sql
-- 以 owner 身份，在 --rbac 连接中执行。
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

## 下一步

- [认证与权限](authentication.md)
- [工作空间与 RBAC](../../operations/workspace-and-rbac.md)
- [兼容性](compatibility.md)
