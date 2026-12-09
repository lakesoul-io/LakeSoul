# PostgreSQL 行级安全与列级权限实施计划

Status: Phase A–E and the P3 role/catalog work are implemented. P0 authorization
hardening started 2026-12; P0-1 (vector table-function guard) is implemented on
`feature/pg-acl-p0-vector-rls`, P0-2/P0-3 remain. Flight integration stays out
of scope. Scope approved 2026-11-30.

## 1. 目标与范围

在 `postgres-lakesoul`（pg-wire SQL 网关）实现 PostgreSQL 语法的行级安全和
列级权限，复用现有表/namespace ACL、domain 隔离、ACL 版本化缓存和 prepared
plan 重规划机制。

第一版范围：

- `ALTER TABLE ... ENABLE / DISABLE / FORCE / NO FORCE ROW LEVEL SECURITY`
- `CREATE POLICY` / `ALTER POLICY` / `DROP POLICY`
- `GRANT / REVOKE SELECT|INSERT|UPDATE (column)`
- `SET / SHOW row_security`
- `pg_policies` / `pg_class.relrowsecurity` / `has_table_privilege` /
  `has_column_privilege` 的最小兼容面
- S3 proxy 对受限表 fail-closed：直连 job 用户没有完整行/列权限时报错

后续（不在本计划内）：

- Flight SQL 强制执行（复用同一套 `lakesoul-datafusion` 规则）
- Spark/Flink/Python 直连引擎内的行过滤/列裁剪（第一版只做 S3 proxy 闸门）
- 策略表达式中的子查询、聚合、窗口、volatile 函数
- 事务块内 policy/RLS DDL、完整 `pg_dump` 兼容、`ON CONFLICT DO UPDATE`
  的完整 PG 组合语义

## 2. 已确认的取舍

- 表级权限模型保持现有 `ro / rw / none`，新增 `table_column_acl` 做列级叠加。
  表级 `rw` 覆盖所有列和所有命令；表级 `ro` 覆盖所有列的 SELECT。
- 只要表上存在显式的 domain 级授权（`table_acl` 或 `table_column_acl` 中
  `grantee_kind = 'domain'`），同 domain 默认 `ro` 被替换为这些显式授权。
  这样 `GRANT SELECT (a) TO PUBLIC` 才能真正限制同 domain 用户。
- RLS/列级限制在 SQL 网关强制执行；直连对象存储由 S3 proxy 拒绝：
  - RLS 开启且用户受策略约束（非 owner，或 owner 但 FORCE，且非 domain admin）
  - 用户没有完整表级读（只有部分列 SELECT）
  - 写路径同理：没有表级 `rw` 或受 RLS 约束
- 第一版不实现 Flight；`PolicySession` / 规则放在 `lakesoul-datafusion`，
  后续 Flight 直接复用。

## 3. 权限语义

### 3.1 行策略

- `PERMISSIVE` 策略之间 OR，`RESTRICTIVE` 策略之间 AND。
- 组合：`(OR permissive USING) AND (AND restrictive USING)`。
- 某命令没有 permissive 策略时默认拒绝。
- `USING` 缺省为 `true`；`WITH CHECK` 缺省沿用 `USING`。
- `SELECT` / `DELETE` 不允许 `WITH CHECK`；`INSERT` 不允许 `USING`。
- owner 默认绕过；`FORCE ROW LEVEL SECURITY` 后 owner 也受约束。
- domain admin 按 superuser 类比，始终绕过。
- `SET row_security = off` 时，受约束用户命中受限表返回 `42501`。
- `UPDATE` / `DELETE` 需要读时，在命令 `USING` 之外叠加 SELECT 策略。
- `RETURNING` 的行必须满足 SELECT 策略，否则 `42501`。
- 策略角色：`PUBLIC`、同 domain 用户名、`domain.user` 跨域用户。
- 表达式只允许表列、`current_user`、`session_user`、
  `current_setting(...)`、`lakesoul_current_domain()` 和 stable/immutable
  标量函数；拒绝子查询、聚合、窗口、集合返回函数和 volatile 函数。

### 3.2 列级权限

- 表级 `rw`：所有列、所有命令。
- 表级 `ro`：所有列的 SELECT。
- 否则按列检查 `select` / `insert` / `update`。
- `DELETE` / `TRUNCATE` 没有列级权限，要求表级 `rw`。
- `SELECT *` 要求所有列可读；`SELECT count(*)` / `SELECT 1` 要求表级读或
  任意列 SELECT。
- WHERE / ORDER BY / GROUP BY / JOIN ON / SET 表达式读取的列要求 SELECT。
- UPDATE 赋值列要求 UPDATE；读取列要求 SELECT。
- INSERT 检查显式列清单；无列清单时检查所有列。
- RETURNING 列要求 SELECT。
- 跨 domain：列级 SELECT 允许；列级 INSERT/UPDATE 拒绝。
- namespace `ro` 仍然是写上限。
- public / lake-public 表不接受列级 ACL。

## 4. 元数据模型

新增三张表（`meta_init.sql` + `V4000001__release_4_1_0.sql`）：

```sql
create table if not exists table_rls (
    table_id   text primary key references table_info (table_id) on delete cascade,
    enabled    boolean not null default false,
    forced     boolean not null default false,
    updated_by text not null,
    updated_at timestamptz not null default now()
);

create table if not exists row_policy (
    table_id    text not null references table_info (table_id) on delete cascade,
    policy_name text not null,
    permissive  boolean not null default true,
    command     text not null default 'all'
                check (command in ('all','select','insert','update','delete')),
    roles       text[] not null default '{}',
    using_expr  text,
    check_expr  text,
    created_by  text not null,
    updated_at  timestamptz not null default now(),
    primary key (table_id, policy_name),
    check (command not in ('select','delete') or check_expr is null),
    check (command <> 'insert' or using_expr is null)
);

create table if not exists table_column_acl (
    table_id       text not null references table_info (table_id) on delete cascade,
    grantee_domain text not null,
    grantee_kind   text not null check (grantee_kind in ('user','domain')),
    grantee        text not null,
    column_name    text not null,
    privilege      text not null check (privilege in ('select','insert','update')),
    granted_by     text not null,
    updated_at     timestamptz not null default now(),
    primary key (table_id, grantee_domain, grantee_kind, grantee, column_name, privilege)
);
```

`roles` 使用 `public` / `alice` / `team_b.bob`，空数组表示 `PUBLIC`。

`meta_rbac_init.sql` 为三张新表安装 RLS：读按表可见性，写按
`lakesoul_can_manage_table`；并授予 metadata 角色 SELECT。

## 5. 实施阶段

Status: Phase A–E implemented in this branch; the only remaining scope is
Flight integration and the optional psql `\d` / `information_schema` display.

### Phase A: 元数据与 ACL 模型（完成）

- [x] 新增三张表、索引、迁移脚本。
- [x] `meta_rbac_init.sql` 安装新表 RLS/授权。
- [x] `lakesoul-metadata/src/acl.rs`：`RowPolicy`、`PolicyCommand`、
      `PolicyRole`、`ColumnPrivileges`，扩展 `TableAccess`。
- [x] `AclView::load` / `load_table` / `load_table_by_path` 加载策略和列授权。
- [x] `AclView::fingerprint` 纳入策略/列授权；`AclEntry.version` 随之递增。
- [x] 同 domain 默认 `ro` 的显式 domain 授权替换规则。
- [x] `is_visible()`、`subject_to_rls()`、按命令/列的解析 API。
- [x] 单测：`lakesoul-metadata/tests/acl_resolution.rs`。

### Phase B: DDL（完成）

- [x] `postgres-lakesoul/src/policy.rs`：`PolicyStatementHook` 处理
      `CREATE/ALTER/DROP POLICY`。
- [x] 策略表达式校验：boolean、列存在、拒绝不支持的构造。
- [x] `ALTER TABLE ... ENABLE/DISABLE/FORCE/NO FORCE` 由同一个 hook 处理，
      通过 `PolicyChange::SetTableRls` 走 metadata 事务。实现与计划略有不同：
      RLS 不能与其它 ALTER 动作混在一条语句里，事务块内 DDL 仍拒绝。
- [x] `grant.rs` 支持 `SELECT/INSERT/UPDATE (columns)`；`AclChange` 增加
      列级 grant/revoke；`apply_acl_changes` 在同一事务写入。
- [x] `server.rs` 注册 hook。
- [x] DDL 后 `refresh_acl_now()` + `settings.bump()`。
- [x] 测试：策略/列授权 DDL、SQLSTATE、同连接立即可见。

### Phase C: 读路径强制执行（完成）

- [x] `postgres-lakesoul/src/policy_rules.rs`（共享规则暂放 pg-wire）：
      `PolicySession`、`PolicyContext`、`RowPolicyRule`、`ColumnPrivilegeRule`、
      `AclError`。
- [x] analyzer 规则插在最前（TypeCoercion 之前）；给 `TableScan` 加
      `USING` Filter；`row_security=off` 返回 `42501`。
- [x] optimizer 规则放最后；在 projection pushdown 之后检查
      `TableScan.projection`。
- [x] RLS 条件不放入 `TableScan.filters`；处理 projection/fetch/EXPLAIN。
- [x] `PolicySession` 挂到 pg-wire session config；`Weak<SessionContext>`
      用于解析策略 SQL。
- [x] `row_security` SET/RESET/DISCARD/set_config。
- [x] prepared plan：fingerprint/version 触发 `replan_if_stale`。
- [x] 测试：SELECT/count(*)/owner/FORCE/permissive/restrictive、
      跨连接撤销、prepared plan 的 `ALTER POLICY` 重规划。

### Phase D: 写路径强制执行（完成，含明确限制）

- [x] `lakesoul_rls_assert(predicate, table)` UDF；错误映射 `42501`。
- [x] INSERT/COPY FROM：列级 INSERT + `WITH CHECK`。
- [x] UPDATE：`USING` + `WITH CHECK` + 列级 UPDATE/SELECT。
- [x] DELETE：`USING` + 列级 SELECT（WHERE/RETURNING）。
- [x] `UPDATE ... RETURNING` / `INSERT ... RETURNING`（P3-D1）：写输入和返回
      输入分开，返回行经过 `SELECT` 策略过滤并按返回列检查列级 `SELECT`；
      通过写 `WITH CHECK` 但不满足 `SELECT` 策略的行写入但不返回；
      `DELETE ... RETURNING` 同样走 SELECT 策略。
- [x] 受限表上的 `ON CONFLICT DO UPDATE`（P3-D2）：待插入行应用 INSERT
      `WITH CHECK`，匹配行应用 UPDATE `USING` / `WITH CHECK`；冲突查找跳过
      SELECT 行策略，由显式 assert 检查 UPDATE 策略。CDC/custom-merge 的
      legacy 全行形式仍拒绝。
- [x] `ON CONFLICT DO NOTHING ... RETURNING`（P3-D3）：冲突查找同样跳过
      SELECT 行策略；每个提议行经过 INSERT `WITH CHECK`，返回行经过 SELECT
      策略和列级授权。`DO NOTHING` 不读旧行，因此不应用 UPDATE 策略。
- [x] 测试：违规 insert/update/delete、WITH CHECK、COPY、RETURNING
      （RLS、列级授权和 `DO NOTHING ... RETURNING`）。

### Phase E: 直连闸门、Catalog、文档（完成）

- [x] `rbac.rs` 路径校验解析完整 `TableAccess`；S3 proxy 对受限表 fail-closed。
      新增 SECURITY DEFINER `lakesoul_direct_access_restricted_by_path`
      让 domain-scoped sidecar 也能解析。
- [x] `pg_class.relrowsecurity/relforcerowsecurity`：project-side relation
      planner 包装 stock `pg_class`，用 session ACL UDF 替换两列；不需要
      fork 改动。
- [x] `pg_policy` / `pg_policies`：project-side relation planner 构建虚拟表；
      `polrelid` 在 scan 时从 stock `pg_class` 取同一份 OID。
- [x] `has_table_privilege` / `has_column_privilege` /
      `has_any_column_privilege` ACL-aware UDF；`pg_get_expr` 改为文本
      passthrough。
- [x] psql `\d` 展示：项目侧改写 psql 的 `pg_policy` 查询，绕开 fork 的
      兼容 blacklist；已验证 `Policies:` 与
      `Policies (forced row security enabled):` 输出。
- [x] `information_schema.column_privileges`：表级权限展开到所有列，显式列级
      grant 覆盖对应列。
- [x] `information_schema.table_privileges`：表级 `ro/rw` 展开为
      SELECT/INSERT/UPDATE/DELETE/TRUNCATE 行。
- [x] `pg_class.relacl`：追加当前用户的 `{user=letters/grantor}`；项目侧改写
      psql `\dp` 的 `ARRAY(SELECT ...)` 查询，已验证 `\dp` 输出。
- [x] 策略谓词读取的列不再要求用户的列级 SELECT（`PolicySession::policy_columns`），
      显式引用策略列仍然检查。
- [x] RLS 表上的 `INSERT ... ON CONFLICT DO NOTHING` 和 `DO UPDATE`、
      `DO NOTHING ... RETURNING` 均允许（见 Phase D 的 P3-D2/P3-D3）。
- [x] 更新 `dev/pg-table-acl-design.md` 的 RLS/列级章节。
- [x] 测试：S3 proxy 拒绝（`rbac.rs` 单测）、catalog 查询
      （`rls_contract::catalog_compat_contract`，含 psql 原始查询、
      `relacl`、`table_privileges` 与 `column_privileges`）、策略列交互和
      `ON CONFLICT DO NOTHING`。

## 6. 关键实现约束

- RLS Filter 必须保持在 `TableScan` 上方，不能依赖 provider 的 filter
  pushdown；LakeSoul provider 的 `supports_filters_pushdown` 目前不返回
  `Exact`，测试要锁住这个不变量。
- 列级 SELECT 检查在 optimizer 末尾做，看到的是 projection pushdown 后的
  `TableScan.projection`；DML 目标表由 hook 按 AST 精确检查，optimizer 规则
  通过 `PolicyContext` 跳过。
- 同一连接 DDL 后立即刷新 ACL 并 bump；其他连接受固定 5s TTL 限制。
- prepared plan 的 `replan_if_stale` 必须从 SQL 重新解析，丢弃旧策略 Filter。
- 策略表达式解析在 analyzer 规则里通过 `Weak<SessionContext>` upgrade 后调用
  `create_logical_expr`；避免在 `ConfigOptions` 里持有强引用形成循环。
- `row_security` 的 SET 已经会 bump settings generation；无需额外重规划逻辑。

## 7. 验收

- 现有 `acl_contract` / `rbac_contract` / metadata 全量测试保持通过。
- 新增 `rls_contract` / `column_acl_contract` 覆盖上述语义和绕过路径。
- clippy、fmt、workspace check 通过。
- S3 proxy 测试：RLS/部分列授权用户直连返回 `42501`；owner/admin 放行。
- 部署前置：新 server 启动前执行 metadata 迁移并重跑
  `meta_rbac_init.sql`；建议启动时检查 `to_regclass('row_policy')`。

## 8. P0 权限加固（2026-12，进行中）

P3 合并后复审发现仍有绕过和语义不一致的路径。按风险排序，先处理能在
pg-wire 内闭环的项；Flight 和直连引擎继续只做边界约束。

### P0-1 向量表函数（本分支）

- [x] `lakesoul_vector_search_batch` / `lakesoul_vector_search_batch_from_table`
      在物理 scan 前安装 `VectorBatchGuard`，检查目标表和 query 源表：
      - 表必须在当前 namespace/schema 中可见；
      - 必须有表级 SELECT（只有列级授权时拒绝，避免绕过列权限）；
      - 不得受 RLS 约束（`subject_to_rls()` 为真时拒绝，返回 `0A000`）。
- [x] `--rbac` 会话安装 guard；非 RBAC 会话保持原行为。
- [x] guard 的拒绝走 `AclError`，保持 `42P01` / `42501` / `0A000` 的
      SQLSTATE 语义。
- [x] contract test：
      - RLS 目标表上拒绝向量检索；
      - RLS query 源表上拒绝 `_from_table`；
      - 只有列级 SELECT 的表上拒绝；
      - owner（不受 RLS 约束）仍可使用。
- 说明：普通 `ORDER BY vec <-> ...` 走逻辑 `TableScan`，继续由
  `RowPolicyRule` / `ColumnPrivilegeRule` 过滤；这里只堵内置表函数的
  物理 scan 旁路。

### P0-2 角色属性与用户生命周期

- [x] `BYPASSRLS` / `SUPERUSER`：`rolsuper` / `rolbypassrls` /
      `base_super_admin_role` 成员作为全局 RLS bypass；域管理员可通过
      `ALTER USER ... BYPASSRLS/NOBYPASSRLS` 授予域级 bypass，审计字段
      `domain_user.bypass_rls_by/at`。只 bypass RLS，不绕过表/列 ACL。
- [ ] `NOINHERIT`、`CONNECTION LIMIT`、`rolconfig`：仍未执行。
- [x] `VALID UNTIL` / `NOLOGIN`：域级 `ALTER USER ... NOLOGIN/LOGIN`、
      新建 `--rbac` 连接的真实 role 检查；`ALTER USER ... PASSWORD` /
      `DROP USER` 返回 `0A000`，由 metadata 超级管理员处理真实 role。
- [ ] token/连接撤销：至少给出轮换流程；如果实现，补 `pg_stat_activity`
      和强制断开路径。

### P0-3 database 级权限

- [x] `CREATE DATABASE` 要求 `CREATEDB`、superuser 或 domain admin；
      namespace `ro/rw` 不覆盖建库。
- [x] `has_database_privilege` 按 namespace ACL 返回。
- [ ] `pg_database.datdba`/`datacl` 反映真实 owner 和授权。
- [ ] `GRANT/REVOKE ON DATABASE`（可后置；先做 `CREATE` 闸门）。

### P0-4 边界（暂不在本分支）

- [ ] Flight SQL 强制执行；接入前保持不暴露。
- [ ] Spark/Flink/Python 直连的行/列裁剪；继续由 S3 proxy fail-closed，
      并要求对象存储只能经 proxy 访问。

### P0 验收

- [ ] `cargo check --workspace --all-targets --profile test-fast`。
- [ ] `lakesoul-metadata` / `postgres-lakesoul` 相关 contracts 通过。
- [ ] 新 contract 覆盖上述拒绝路径；非 RBAC 路径不回归。
- [ ] `dev/pg-table-acl-design.md` 和 `website/docs/engine/postgres/row-level-security.md`
      同步限制说明。
