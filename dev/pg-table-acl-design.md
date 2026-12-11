# PostgreSQL 表级 ACL 设计

Status: implemented in PR #1316; table-level SQL `GRANT` / `REVOKE` added in
PR #1317. The user directory, `CREATE USER`, token validation, federation ACL
and the read-path audit fixes landed in PR #1319. PR #1329 additionally scopes
owner/admin rights to the session domain and applies the same model to Flight
and the SQL management helpers. This note records the model and the decisions
behind it.

## 1. 目标

在现有 domain 隔离之上，增加表级 ACL，使 LakeSoul metadata（PostgreSQL）
的直接访问路径（Spark / Flink / Python / 任意代码）和 PG wire 路径都能执行
同一套权限规则。

核心约束：

- **domain 是硬租户边界**。没有授权时，跨 domain 的 namespace 和表完全不可见，
  返回“不存在”，不是“无权限”。
- **ACL 是叠加，不是替代**。同 domain 的默认权限由新模型决定，ACL 只做进一步
  收紧或显式授权。
- **任意代码可以直连 PostgreSQL metadata**，因此直接访问路径必须由数据库
  RLS 执行 ACL，不能只在 JVM/Rust 应用层检查。
- **PG wire 的客户端不是 metadata DB 用户**，所以 PG wire 的客户端 ACL 在应用层
  执行；数据库连接本身仍受它所使用的 PG 角色/domain 的 RLS 限制。
- **S3 proxy 是直接访问路径的存储层闸门**。多租户环境中，Spark/Python 等可执行
  代码的作业必须通过 S3 proxy sidecar 访问对象存储，否则仅靠 metadata RLS
  无法阻止代码直接读取文件。

## 2. 权限模型

### 2.1 新默认

| 主体 / 表 | 权限 |
| --- | --- |
| owner（`table_info.creator`，且对象 domain 在当前会话域内） | rw + DDL |
| space admin（该 domain 的 admin，且对象 domain 在当前会话域内） | domain 内所有表 rw + DDL |
| 同 domain 其他用户，无 ACL | **ro** |
| 同 domain 用户，ACL `rw` | rw |
| 同 domain 用户，ACL `ro` | ro |
| 同 domain 用户，ACL `none` | 不可见 |
| 跨 domain，ACL `ro` | 可见、只读 |
| 跨 domain，无 ACL | 不可见 |
| 跨 domain，ACL `rw` | 授权 API 拒绝；历史数据按 ro |
| `public` / `lake-public` 表 | rw；完全忽略 ACL/domain |

namespace：

| 主体 | 权限 |
| --- | --- |
| owner / space admin（且对象 domain 在当前会话域内） | rw + 创建/删除 namespace |
| 同 domain 用户，无 ACL | rw：可列目录、可建表 |
| 同 domain 用户，ACL `ro` | 可列目录、可读表，不可建表 |
| 同 domain 用户，ACL `none` | 不可见 |
| 跨 domain，任意表被授权 | namespace 可见，只读；不可建表 |
| 跨 domain，无授权 | 不可见 |
| `public` namespace | rw：所有 domain 可列、可建表 |

说明：

- 表的 `domain` 与 namespace 的 `domain` 独立。`public` namespace 中的表若由
  team A 创建，其 `table.domain = team_a`，仍按 team A 的规则；只有
  `table.domain in ('public', 'lake-public')` 才是全局开放。
- 同 domain 默认 ro 是新行为。存量表通过迁移脚本一次性写入 domain rw 授权，
  保持升级前现有表的可写行为；升级后新建表使用新默认。
- `public` / `lake-public` 表不参与 ACL。授权 API 应拒绝为它们写 ACL 行。
- 无授权 = `42P01`（不可见）。可见但只读时写 = `42501`。

### 2.2 解析顺序

对表：

1. `table.domain in ('public', 'lake-public')` -> `rw`
2. `user == table.creator` 且 `table.domain` 在当前会话域内 -> `rw`（owner）
3. `user` 是 `table.domain` 的 space admin 且 `table.domain` 在当前会话域内 -> `rw`
4. exact user ACL -> 值（跨 domain `rw` 降为 `ro`）
5. group ACL（后续版本）-> 值
6. domain grant ACL -> 值
7. 同 domain -> `ro`
8. 其他 -> `none`

对 namespace：

1. `namespace.domain in ('public', 'lake-public')` -> `rw`
2. `user == namespace.creator` 且 `namespace.domain` 在当前会话域内 -> `rw`
3. `user` 是 `namespace.domain` 的 space admin 且 `namespace.domain` 在当前会话域内 -> `rw`
4. exact user / domain namespace ACL -> 值
5. 同 domain -> `rw`
6. 跨 domain 且该 namespace 下至少一张表可见 -> `ro`
7. 其他 -> `none`

owner / space admin 是对象所在 domain 内的身份，不是跨域通行证。pg-wire 用
token 的 `group` 作为当前会话域；S3 proxy 用请求携带的 domain。用其他 domain
的 token 访问时 owner/admin 不生效，只有显式跨域 `ro` 授权可见。

`effective = min(namespace_privilege, table_privilege)`，`rw > ro > none`。
namespace 的 `ro` 是写的上限：即使表 ACL 为 `rw`，namespace 为 `ro` 时也不能写。

### 2.3 直连用户与 session 用户

权限判定必须区分两种调用方：

- **直连用户**：Spark / Flink / Python job 直接连接 metadata PostgreSQL。连接
  user 就是实际用户，domain 来自 `LAKESOUL_CURRENT_DOMAIN`（metadata client
  连接时写成 session GUC `lakesoul.current_domain`）。权限由 RLS + metadata ACL
  函数按连接 `user/group` 判定，不依赖任何中间服务的账号。
- **session 用户**：pg-wire / Flight 接受带 token 的连接，使用共享的 privileged
  metadata client。应用层必须用 token 的 `sub/group` 再走一遍 ACL resolver；
  不能用 metadata 连接账号的身份代替 session 身份。`CREATE USER` / `GRANT` 的
  管理权检查也使用 session user/group，而不是 cluster write domain。

`verify_permission_by_table_name()` / `verify_permission_by_table_path()` 是
session 服务共用的入口，必须按显式 `(user, group)` 解析完整 ACL（含跨域 `ro`
与 public 规则），不能只判断表是否存在。

## 3. 元数据模型

### 3.1 `table_acl`

```sql
create table table_acl (
  table_id       text not null references table_info(table_id) on delete cascade,
  grantee_domain text not null,
  grantee_kind   text not null, -- 'user' | 'group' | 'domain'
  grantee        text not null, -- user id / group name / '*' for domain grant
  privilege      text not null, -- 'ro' | 'rw' | 'none'
  granted_by     text not null,
  updated_at     timestamptz not null default now(),
  primary key (table_id, grantee_domain, grantee_kind, grantee)
);

create index table_acl_grantee_idx
  on table_acl (grantee_domain, grantee_kind, grantee, privilege, table_id);
```

`grantee_kind = 'domain'` 表示“table.domain 下所有用户”；一行即可表达
存量表的 domain rw 授权。`grantee_kind = 'user'` 的 `grantee_domain` 是被授权者
所在 domain，用于解决不同 domain 同名用户。

### 3.2 `namespace_acl`

同 `table_acl`，主键为 `(namespace, grantee_domain, grantee_kind, grantee)`，
外键引用 `namespace(namespace) on delete cascade`。跨 domain 只允许表级授权，
namespace ACL 只用于同 domain 的精细控制。

### 3.3 `domain_admin`

```sql
create table domain_admin (
  domain    text not null,
  user_name text not null,
  primary key (domain, user_name)
);
```

一个 domain 多行，支持多个 space admin。迁移时从旧的 `_admins` PG role 成员
回填；新控制台/管理 API 直接维护该表。直接连接路径的 RLS 同时兼容旧的
`pg_has_role(user, domain || '_admins', 'member')`。

### 3.4 `creator`

`table_info` 和 `namespace` 增加 `creator text default current_user`。

- 直接连接路径：默认 `current_user`，即 job 用户，owner 正确。
- PG wire：建表时显式写客户端 JWT 用户，不能使用 `DEFAULT current_user`
  （那会是 cluster 的 metadata 用户）。
- 存量表：迁移脚本只在列不存在时添加并把存量行置为该 domain 的 admin；
  已有列不修改。由于存量表同时获得 domain rw 授权，数据读写不依赖 creator；
  DDL 由 owner 或 space admin 执行。

## 4. RLS 实现

### 4.1 SQL helper

`meta_rbac_init.sql` 创建以下 `STABLE SECURITY DEFINER` 函数，固定
`search_path`，只返回 `ro/rw/none`：

- `lakesoul_table_privilege(table_id text, user_name text) returns text`
  (PL/pgSQL role-derived domains, used by RLS)
- `lakesoul_table_privilege(table_id text, user_name text, domain text)`
  (explicit domain, used by the S3 proxy)
- `lakesoul_table_privilege_for_domains(table_id text, user_name text, domains text[])`
- `lakesoul_table_privilege_by_path(path text, user_name text, domain text)`
- `lakesoul_namespace_privilege(namespace text, user_name text) returns text`
- `lakesoul_is_domain_admin(domain text, user_name text) returns boolean`
- `lakesoul_current_domains(user_name text) returns text[]`

`SECURITY DEFINER` 让函数可以读 `table_info`、`table_acl`、`domain_admin`，
不受这些表自身 RLS 的递归影响。函数的 owner 是执行 RBAC 初始化脚本的管理员；
`search_path` 固定为 `pg_catalog, public`，`EXECUTE` 只授予 metadata 角色。

owner/admin 分支只在 `table.domain = ANY(p_domains)`（namespace 为
`namespace.domain = ANY(u.domains)`）时生效。显式 domain overload 的
`p_domains` 是 session 服务传入的 token group，因此跨域请求不会继承
owner/admin 身份；直接连接路径的 domain 来自
`LAKESOUL_CURRENT_DOMAIN` 写入的 `lakesoul.current_domain` GUC。这个 GUC 只是
**选择器**：只能从用户已有的 domain 角色成员关系中收窄，不能授予新 domain；
选择不存在的 domain 会得到空集合（fail closed）。没有设置 GUC 时使用全部
domain 角色成员关系。

表级 privilege 还会被 namespace privilege 取 `min`：同域 namespace `none` 隐藏
表，namespace `ro` 把表 `rw` 降为只读；跨域表授权仍让 namespace 只读可见。
RLS 的 2 参数 `lakesoul_table_privilege()` 和 session 服务（pg-wire / Flight）
按 id、按路径、按表名解析时都使用这个 effective privilege。

pg-wire 的 ACL entry 按 `(user, domain)` 在多条连接间共享，但 prepared plan 的
generation 是连接级的。`AclEntry` 因此带有单调递增的 view version，prepared
statement 在规划前记录它、执行时再比较：即使其它连接消费了 refresh，旧 plan
也会被判定过期并重新规划。`meta_init_for_local_test.sh` 会安装 RBAC helper，
所以该语义在本地/CI 测试库中都会被执行到。

`lakesoul_can_manage_table()` / `lakesoul_can_manage_namespace()` 也带同样的
domain gate，否则会出现“读不到但能改 ACL/元数据”的不一致。

### 4.2 policy

直接连接路径下，`current_user` 是 job 用户：

- `namespace`：SELECT 要求 namespace privilege != none；INSERT 允许同 domain
  用户创建；UPDATE/DELETE 仅 creator 或 space admin。
- `table_info`：SELECT 要求 table privilege != none；INSERT 要求 namespace
  privilege = rw，且 `creator = current_user OR space admin`；UPDATE/DELETE
  仅 creator 或 space admin。
- `table_name_id` / `table_path_id`：SELECT 通过 `table_id` 的 table privilege；
  INSERT/UPDATE/DELETE 要求 table privilege = rw。
- `partition_info` / `data_commit_info`：SELECT 通过 `table_id` 的 table
  privilege；写要求 rw。
- `table_acl` / `namespace_acl`：SELECT 允许所有 metadata 用户（PG ACL 目录
  本来可读）；写仅 table/namespace 的 space admin。ACL 写策略通过 helper
  判断，避免 domain admin 修改其他 domain 的授权。
- `domain_admin`：SELECT 允许所有 metadata 用户；写仅 super admin。

旧的 `read_policy` / `domain_only_policy` 必须先 `DROP POLICY IF EXISTS`，
不能只追加 ACL policy：PostgreSQL 多个 PERMISSIVE policy 是 OR，旧 policy
存在会让 ACL 失效。

### 4.3 可见性

- 无授权：`42P01`，不暴露表存在。
- 表可见但只读：写操作 `42501`。
- 跨 domain 被授权 ro：在可见 namespace 中列出该表，只列授权表，不列同
  namespace 下其他未授权表。
- `SHOW DATABASES`：同 domain / public / 该 namespace 下至少一张表对当前用户
  可见时才显示。

## 5. PG wire 应用层

PG wire cluster 的 metadata 连接使用 cluster 服务账号；客户端 JWT 用户不是
DB 用户。因此：

- 客户端 ACL 在应用层解析，与应用层 catalog 过滤一致。
- cluster metadata 账号仍需受 RLS/domain 约束；写入的 domain 为 cluster 启动
  domain。
- 客户端权限不能超过 cluster 权限：`effective = cluster 权限 ∩ 客户端 ACL`。
- 建表 domain = cluster domain；`creator` = 客户端 JWT 用户。
- 跨 domain 只读：客户端通过 ACL 解析，不依赖连接的是哪个 cluster；cluster
  metadata 账号必须能读到跨 domain 的 metadata/ACL（catalog reader / owner），
  这些账号是受信任的服务账号，客户端不会拿到它们的凭据。应用层仍是最终闸门。
  S3 proxy sidecar 的 metadata 账号同理，或使用 ACL 函数（函数存在时 Rust
  解析器优先调用）。
- 跨 domain 读写请求：写直接 `42501`；`public` 表例外，public 完全开放。
- 未配置 `--rbac` 时保持现有行为，不启用 ACL。

实现：

- `lakesoul-metadata::acl::AclView` 从 PostgreSQL 读取 namespace/table/ACL/
  domain_admin，解析成每用户的可见视图。
- `PgSession` 持有 `AclEntry`；每个语句前由 `AclRefreshHook` 按 TTL 刷新，
  并更新 `PgDatabaseCatalogList` 的可见 database。新建连接强制刷新一次，
  看到最近的 grant/revoke；已有连接按 5 秒 TTL 刷新。
- 共享 cluster 可通过 `--rbac-domain` / `LAKESOUL_PG_RBAC_DOMAIN` 固定写入
  domain；未设置时沿用 token 的 `group`。跨 domain 客户端只能读。
- 新表或另一个引擎刚创建的表不在缓存视图时，catalog/写检查按单表 live
  查询一次，不用等整张 ACL 视图刷新。
- `PgPublicSchema` 用 `AclView` 过滤 `table_names`/`table`/`table_exist`/
  `deregister_table`。
- INSERT/UPDATE/COPY FROM/DDL hook 在解析目标表后检查写权限；只读目标返回
  `42501`，不可见目标返回 `42P01`。
- DDL 建表检查 namespace 写权限，写入 `creator = 客户端用户`，domain 使用
  cluster domain。

### 5.1 SQL GRANT/REVOKE

pg-wire 在应用层实现表级 `GRANT` / `REVOKE` 子集，不追求完整 PostgreSQL：

```sql
GRANT { SELECT | INSERT | UPDATE | DELETE | TRUNCATE | ALL }
  ON [TABLE] table [, ...] TO grantee [, ...];

REVOKE { SELECT | INSERT | UPDATE | DELETE | TRUNCATE | ALL }
  ON [TABLE] table [, ...] FROM grantee [, ...];
```

- grantee 可以是同 domain 用户名、`domain.user`（跨 domain，只读）或
  `PUBLIC`（写入 table 所在 domain 的 domain grant）。
- `SELECT` -> `ro`；`INSERT/UPDATE/DELETE/TRUNCATE/ALL` -> `rw`。跨 domain
  的写权限直接拒绝（`0A000`）。
- `REVOKE` 写权限把 `rw` 降为 `ro`；`REVOKE SELECT`/`ALL` 对同 domain 用户
  写显式 `none`，对跨 domain 用户删除 ACL 行。
- owner 或 domain admin 才能执行；不可见表返回 `42P01`，可见但无管理权返回
  `42501`；public 表不接受 ACL。grantee 名字按原样保存，没有全局用户目录做
  存在性校验，允许先授权、后建用户。
- `ON ALL TABLES IN SCHEMA public` 枚举当前 namespace 的表，public 表跳过；
  任一非 public 表不可管理则整条语句失败。
- 语句在 metadata 中单事务提交，但 pg-wire 事务块内不支持（与 DDL 一致）。
- 角色成员目录已经接入：`pg_roles` / `pg_auth_members` 来自 metadata 的
  PostgreSQL catalog，`GRANT role TO user` / `REVOKE role FROM user` 修改真实
  PostgreSQL 成员关系。对非登录 role 的表/列授权使用 `group` grantee，
  通过 `lakesoul_user_is_role`（即 `pg_has_role`）解析到成员；role policy 的
  `TO role` 也按成员关系匹配。`SET ROLE` / `RESET ROLE` 支持 session 级切换
  effective user（事务块内拒绝）；`CREATE ROLE` 仍不做；
  列级权限见 10.6。ACL 变更当前连接立即生效，其他连接和 S3 proxy 在 5 秒 TTL
  内生效。
- `WITH GRANT OPTION` 允许持有者转授同一权限：表级授权分别记录
  `select_grant_option` / `write_grant_option`，列级授权记录
  `grant_option`；授权行的 `granted_by` 是 effective user（`SET ROLE` 后为
  被选中的 role）。`REVOKE GRANT OPTION FOR` 只清除选项；普通 `REVOKE` 和
  grant-option 撤销默认 `RESTRICT`，存在被撤销者发出的授权时返回 `2BP01`，
  `CASCADE` 递归撤销。`has_table_privilege` / `has_column_privilege` 接受
  `... WITH GRANT OPTION`，catalog 的 `is_grantable` 与 `relacl` 的 `*`
  也反映该选项。grantor 链只有一层存储：同一 grantee 的授权行只保留最后一次
  `granted_by`，多个 grantor 的同一权限不能分别撤销；这是当前模型的已知简化。
- ACL 视图刷新后如果可见权限发生变化，连接会 bump prepared-plan generation；
  `Execute` 前重新 plan，避免 revoke 之后旧 plan 继续读表。
- 列级权限、`information_schema.table_privileges` / `column_privileges`、
  `pg_class.relacl` 以及 psql `\d` / `\dp` 的反射见 10.6。

实现位于 `rust/postgres-lakesoul/src/grant.rs`，ACL 写入通过
`lakesoul-metadata::acl::apply_acl_changes` 在一个事务里完成；它按
`table_id` 排序并 `FOR SHARE` 锁表，避免与 `DROP TABLE` 竞态或批量语句死锁。

### 5.2 用户目录与 CREATE USER

pg-wire 增加逻辑用户目录，同时 `CREATE USER` 创建真实 PostgreSQL 登录角色：

```text
domain(domain, creator, ...)
lakesoul_user(user_name, created_by_domain, ...)
domain_user(domain, user_name, disabled, bypass_rls, bypass_rls_by, bypass_rls_at, ...)
```

- `CREATE USER [IF NOT EXISTS] name [WITH] PASSWORD '...'` 只由 cluster 写入
  domain 的 `domain_admin` 执行；普通用户 `42501`；必须显式密码。
- 创建真实 `LOGIN` role，并 GRANT `<domain>`、`<domain>_users`；不授予
  `<domain>_admins`，空间管理员不能创建其他空间管理员。
- 全局用户名：一个 role 可以成为多个 domain 的成员；已存在且由 LakeSoul
  管理的 role，`IF NOT EXISTS` 只补成员关系，不改密码；未登记的 role 拒绝。
- `public` / `lake-public` 不允许普通空间管理员创建用户。
- role 创建、GRANT 和目录写入在同一 metadata 事务中完成；pg-wire 的 metadata
  账号需要 `CREATEROLE`/domain role ADMIN OPTION。
- token CLI 和 `--rbac` 连接都校验 `(sub, group)` 存在于 `domain_user`；连接
  目录缓存 5 秒，失败返回通用 `28P01`。未启用 `--rbac` 的 JWT 部署保持旧行为。
- `ALTER USER name NOLOGIN|LOGIN` 通过 `domain_user.disabled` 做域级禁用/恢复；
  新连接在 5 秒目录缓存内生效，已建立的连接不会主动断开。
- `ALTER USER ... PASSWORD` / `VALID UNTIL` 不由 pg-wire 处理；`DROP USER`
  返回 `0A000`。真实 role 的 `NOLOGIN` / `VALID UNTIL` 会在新建 `--rbac`
  连接时检查。`ALTER USER ... BYPASSRLS/NOBYPASSRLS` 由域管理员在调用者的域内
  授予/回收域级 RLS bypass，并把 `bypass_rls_by` / `bypass_rls_at` 写入
  `domain_user`。全局 RLS bypass 来自真实 role 的 `rolsuper` /
  `rolbypassrls` 或 `base_super_admin_role` 成员；表/列 ACL 仍生效。
  `NOINHERIT` / `CONNECTION LIMIT` / `rolconfig` 仍未执行。

### 5.3 Federation ACL

federation server 和 foreign table 与普通表使用相同的 domain 默认规则：

- `federation.servers` / `foreign_tables` 增加 `domain`、`creator`；
- 同 domain 默认只读，public 对所有 domain 只读；creator 和 domain admin 可写；
- `CREATE SERVER` 由调用者创建，domain = cluster 写入 domain；
- `CREATE FOREIGN TABLE` 需要 server 写权限 + namespace 写权限；
- server DDL、user mapping、foreign table DDL/DML 仅 creator/domain admin；
- `PgPublicSchema` 的 foreign name/provider 列表按 ACL 过滤；
- 存量 federation 对象迁移为 `domain='public'`、creator 为迁移管理员，因此对
  普通用户变为只读；需要写权限时由平台管理员调整。

### 5.4 读路径审计修复

- 隐藏表的 `SELECT` / `COPY` / `DESCRIBE` 的 DataFusion planning error 映射为
  `42P01`，不再返回 `XX000`。
- `SELECT ... INTO` 明确返回 `0A000`，不让 DataFusion 创建 session-local
  memory table。
- `information_schema`/`pg_class` 列表由 ACL 过滤；相关契约测试已补充。
- `pg_roles` 仍由进程内目录提供，`CREATE USER` 后不保证立即完整反射真实 PG
  role；后续用目录加载/同步完善。连接用户首次连接时会登记到该目录，
  `psql \du` 通过重写 `memberof` 列可用；`--rbac` 下 `pg_roles` /
  `pg_auth_members` 从 metadata 的 PostgreSQL catalog 加载，带真实 OID，
  `memberof` 显示直接成员关系。`GRANT role TO user` / `REVOKE role FROM user`
  修改真实 PostgreSQL 成员关系；非登录 role 的表/列/policy 授权按成员关系生效。
  `SET ROLE` / `RESET ROLE` 切换 ACL、policy 和 catalog 使用的 effective user；
  `CREATE ROLE` 仍未实现。

## 6. S3 proxy

S3 proxy 对表路径的访问增加 ACL 检查：

- `GET`/`HEAD`/list -> 需要 `ro` 或 `rw`。
- `PUT`/`POST`/`DELETE` -> 需要 `rw`。
- 跨 domain ro 允许读，拒绝写。
- `public` / `lake-public` 表直接允许读写。
- 非表路径保持现有行为：读拒绝，写/列目录放行。
- `CopyObject` 的 `x-amz-copy-source` 单独按读权限检查；source 可以是表目录
  下的文件，按对象路径前缀解析到所属表。
- List 只允许落在能读的表目录，或租户自己的 scratch/checkpoint/files 前缀；
  bucket 根、namespace 根不再放行。
- ACL 查询通过 `lakesoul_table_privilege_by_path(path, user)` 或 Rust
  `AclView` 完成；缓存要有短 TTL 或显式失效。路径比较使用对象 key，
  `s3://` / `s3a://` / `file:///` 同一对象不会因 scheme 不同而绕过。

## 7. 迁移

### 7.1 新部署

`script/meta_init.sql` 直接包含最新模型：

- `table_acl`
- `namespace_acl`
- `domain_admin`
- `table_info.creator` / `namespace.creator`
- 索引与外键

`script/meta_rbac_init.sql` 只包含最新的角色、函数和 RLS policy。

### 7.2 存量部署

单独脚本 `script/migrate_acl.sql`，不混入 `meta_init.sql` /
`meta_rbac_init.sql`：

1. 创建缺失的 ACL/domain_admin 表和索引；缺失 `creator` 列时添加，并把存量
   行置为该 table/namespace domain 的 admin；已有 `creator` 列不修改。核心
   schema（ACL 表、creator、domain_admin）同时写入 `meta_init.sql` 和 release
   migration，保证走自动 migration 的部署也有对象；本脚本只负责存量数据。
2. 为每张非 public/lake-public 存量表插入一条 domain rw 授权：

   ```sql
   insert into table_acl(table_id, grantee_domain, grantee_kind, grantee,
                         privilege, granted_by)
   select table_id, domain, 'domain', '*', 'rw', 'acl-migration'
   from table_info
   where domain not in ('public', 'lake-public')
   on conflict do nothing;
   ```

3. 从旧的 `_admins` PG role 成员回填 `domain_admin`。
4. 安装/替换 ACL 版 RLS policy（或提示重新执行更新后的
   `meta_rbac_init.sql`）。
5. 输出迁移的表数量、admin 数量。

迁移幂等；可重复执行。

## 8. 测试

- metadata：`AclView` 解析矩阵（owner/admin/同 domain/跨 domain/public/none/
  namespace ro 上限）、`creator`、domain grant、public 跳过 ACL。
- PG wire：`acl_contract.rs` 覆盖同 domain ro/rw/none、跨 domain ro/写拒绝、
  public 开放、SHOW DATABASES/TABLES、`42P01` vs `42501`、owner/domain admin、
  creator=客户端用户、跨 domain 授权不依赖 cluster、ACL 变更后的刷新。
- SQL GRANT/REVOKE：`acl_contract.rs` 覆盖 GRANT/REVOKE 的读写、跨 domain、
  PUBLIC、ALL TABLES、非 owner、public 表、事务块和扩展协议；
  `lakesoul-metadata/tests/metadata_contracts/acl_mutation.rs` 覆盖原子性与折叠语义。
- `WITH GRANT OPTION`：`acl_contract.rs` 覆盖 `has_*_privilege` 的 grant option
  后缀、`is_grantable`、`relacl` 的 `*`、转授、禁止越权转授、`RESTRICT` 的
  `2BP01` 与 `CASCADE`；`acl_mutation.rs` 覆盖选项叠加、`REVOKE GRANT OPTION
  FOR` 保留权限、表/列级级联和跨 domain 列授权。
- catalog 完整性：`rls_contract::catalog_compat_contract` 覆盖
  `polroles oid[]`、`pg_policies.roles name[]`、`role_table_grants` /
  `role_column_grants`、`pg_attribute.attacl`，以及
  `relacl_and_attacl_reflect_explicit_grants` 覆盖多 grantee 的 `relacl`；
  `acl_contract::role_acl_and_policy_contract` 覆盖 `applicable_roles` /
  `enabled_roles`。`view_contract` 覆盖 `ALTER VIEW ... AS`。
- 回归：现有 `rbac_contract`、`session_contract`、`sql_compat`、`copy_contract`
  等。测试 harness 的 out-of-band 表需要补 domain rw ACL，模拟旧表。
- S3 proxy：单元测试 path ACL 读写判断；跨 domain ro 读通过、写 403。
- 迁移：迁移脚本在含存量表/无 creator 列的库上幂等执行。
- 用户：`acl_contract.rs` 覆盖 domain admin 创建真实 role、普通用户拒绝、显式
  密码、重复/IF NOT EXISTS、扩展协议、token 目录校验；token CLI 有离线拒绝和
  目录签发覆盖。
- Federation：`acl_contract.rs` 覆盖同 domain 只读、跨 domain 不可见、creator
  写、非 creator DDL/DML 拒绝。
- 审计：隐藏表 SELECT/COPY/DESCRIBE 为 `42P01`，`SELECT INTO` 为 `0A000`，
  `information_schema` 不列出隐藏表。

## 9. 边界

- v1 不做 group ACL（表结构预留 `grantee_kind`）。
- SQL `GRANT/REVOKE` 覆盖表级和列级子集；namespace ACL 仍由管理 API/直接元数据
  操作维护。角色成员、列级权限和 `WITH GRANT OPTION` 已支持；grantor 链是单层
  简化（见 5.1）。
- v1 不做 `SET ROLE`；P3 已补 session 级 `SET ROLE` / `RESET ROLE`，事务块内仍拒绝。
- `WITH ADMIN OPTION`（role 成员转授）仍未实现；`CREATE ROLE` 非登录 role 也
  未实现。
- HDFS 存储层授权暂不做；对象存储必须通过 S3 proxy 访问。
- `public` / `lake-public` 表完全开放读写；DDL 仍由 creator / space admin
  控制（避免任意用户 DROP 共享表）。
- 同 domain 的 namespace 默认可建表（rw）；表的默认是 owner rw、其他人 ro。
  存量表迁移为 domain rw，升级后新表才使用新默认。
- Federation server/foreign table 复用 domain 默认规则；public federation 对象
  对所有 domain 只读、creator/domain admin 可写（不采用普通 public 表的全开放
  写语义，因为 server 可能持有远端凭据）。
- `CREATE USER` 创建普通用户；`ALTER USER ... NOLOGIN/LOGIN` 支持域级禁用/恢复；
  `DROP USER` 返回 `0A000`；`PASSWORD` / `VALID UNTIL` 由 metadata 超级管理员
  直接修改真实 role。
- 连接时的用户目录校验只在 `--rbac` 下启用；token CLI 在 `domain_user` 表存在时校验，旧 metadata 库保持离线签发。真实 role 的 `NOLOGIN` / `VALID UNTIL` 也只在新建 `--rbac` 连接时检查；`pg_roles` 的完整目录同步后续完善。

## 10. 行级安全与列级权限（2026-11 新增）

第一版在 pg-wire 网关实现 PostgreSQL 语法的行级安全和列级权限；Flight SQL
后续复用同一套规则。

### 10.1 支持的语法

```sql
ALTER TABLE t ENABLE | DISABLE | FORCE | NO FORCE ROW LEVEL SECURITY;
CREATE POLICY p ON t [AS PERMISSIVE|RESTRICTIVE] [FOR ALL|SELECT|INSERT|UPDATE|DELETE]
  [TO PUBLIC|user|"domain.user"] [USING (...)] [WITH CHECK (...)];
ALTER POLICY p ON t RENAME TO p2;
ALTER POLICY p ON t TO ... USING (...) WITH CHECK (...);
DROP POLICY [IF EXISTS] p ON t;
GRANT SELECT|INSERT|UPDATE (column, ...) ON t TO ...;
REVOKE SELECT|INSERT|UPDATE (column, ...) ON t FROM ...;
SET row_security = on|off;
```

RLS 与其它 `ALTER TABLE` 动作不能混在一条语句里；policy/RLS DDL 在事务块内
仍按现有 DDL 规则拒绝。

### 10.2 元数据

- `table_rls(table_id, enabled, forced)`：`relrowsecurity` /
  `relforcerowsecurity`。
- `row_policy(table_id, policy_name, permissive, command, roles, using_expr,
  check_expr)`：`roles` 为空表示 `PUBLIC`。
- `table_column_acl(table_id, grantee_domain, grantee_kind, grantee,
  column_name, privilege)`：`select|insert|update`。
- `AclView` 随表级 ACL 一起加载，并纳入 `fingerprint`；策略/列授权变化会推进
  `AclEntry.version`，prepared plan 由 `replan_if_stale` 从 SQL 重建。
- `meta_rbac_init.sql` 给三张新表安装 RLS：读按表可见性，写按
  `lakesoul_can_manage_table`。

### 10.3 执行语义

- 行策略：permissive 之间 OR、restrictive 之间 AND；某命令没有 permissive
  策略即默认拒绝。owner 默认绕过，`FORCE` 后受约束；domain admin 按 superuser
  类比绕过；`row_security=off` 对受约束用户返回 `42501`。
- UPDATE/DELETE 需要读时，在命令 `USING` 之外叠加 SELECT 策略；RETURNING 行
  必须满足 SELECT 策略。
- 策略表达式只允许表列、`current_user`、`session_user`、
  `current_setting(...)` 和 stable/immutable 标量函数；拒绝子查询、聚合、
  窗口、集合返回函数和 volatile 函数。
- 列级：表级 `rw` 覆盖所有列/命令，`ro` 覆盖所有列 SELECT；否则按列检查。
  `SELECT *` 要求所有列可读，`count(*)` 只要求任意列 SELECT 或表级读。
  只要存在显式 domain 级授权（表级或列级），同 domain 默认 `ro` 被替换为
  显式授权，因此 `GRANT SELECT (a) TO PUBLIC` 能真正限制同 domain 用户。
- `INSERT`/`UPDATE` 的 `WITH CHECK` 由内部 UDF `lakesoul_rls_assert` 执行：
  违规返回 `42501`，不会静默丢行。

### 10.4 规划器落点

- `RowPolicyRule`（analyzer，TypeCoercion 之前）给每个 LakeSoul `TableScan`
  上方加 `USING` Filter；不把 RLS 条件放进 `TableScan.filters`。
- `ColumnPrivilegeRule`（optimizer 最后）在 projection pushdown 之后检查
  `TableScan.projection`；DML 目标表由 hook 按 AST 精确检查。
- DML hook 负责 INSERT/COPY 的 `WITH CHECK`、UPDATE 的 `USING`/`WITH CHECK`、
  DELETE 的 `USING` 和命令级列检查。
- 同一语句可能被 DataFusion 优化两次；`PolicySession` 按 `(source, table)`
  记录已过滤的扫描，避免重复加 Filter。
- 其它引擎在 ACL 刷新前新建的表：按 provider 的 `creator/domain` +
  domain admin 走 fallback identity 解析；显式跨域授权等待下一次刷新。

### 10.5 直连路径

- S3 proxy 的 `verify_permission_by_table_path` 在读写前检查
  `lakesoul_direct_access_restricted_by_path`：RLS 受约束、或只有部分列授权
  的表直接返回 `PermissionDenied`，提示走 SQL 网关。owner（未 FORCE）/
  domain admin 仍可直连。
- Spark/Flink/Python 直连引擎内部不做行/列裁剪；这要求对象存储访问必须经过
  S3 proxy，否则受限表可被绕过。

### 10.6 Catalog 兼容

catalog 兼容完全在项目侧完成，没有改 pinned 的 `datafusion-pg-catalog` fork：

- 一个 per-connection `RelationPlanner` 在 `pg_catalog.pg_class` 的 scan 上方
  join stock `pg_namespace`，把 `relrowsecurity` / `relforcerowsecurity` 替换为
  按 `(nspname, relname)` 读取当前 session ACL view 的 UDF，并在末尾追加 stock
  没有的 `relacl` 列（当前用户的 `{user=letters/grantor}` 文本）；其它
  `pg_class` 列保持 stock catalog 的值。同名的 `public.t` 与 `marts.t` 因此
  各自报告自己的 ACL/RLS。
- 同一个 planner 提供虚拟表 `pg_policy` 和 `pg_policies`：策略来自 ACL view，
  只列出当前连接所在 database 中用户可见的表；`polqual`/`polwithcheck` 以文本
  保存，`pg_get_expr` 覆盖为文本 passthrough。`pg_policy.polrelid` 在 scan 时
  按 `(nspname, relname)` 从 stock `pg_class` 读取 OID，因此可以和 `pg_class`
  join。`polroles` 是 `oid[]`（PUBLIC 为 0，真实 role 用其 OID，JWT-only 用户用
  稳定的合成负 OID）；`pg_policies.roles` 是对应的 `name[]`。
- `pg_attribute` 的 scan 上方 join stock `pg_class` / `pg_namespace`，把
  `attacl` 替换为按 `(schema, table, column)` 读取显式列授权的文本；列上没有
  显式授权时为 NULL。
- 独立安装的 views planner 把 DataFusion 的 `information_schema.views.definition`
  投影成 PostgreSQL 标准的 `view_definition`，并补上只读 updatability 列。
- `pg_views` 从 view catalog 合成 `schemaname`/`viewname`/`viewowner`/
  `definition`；`pg_get_viewdef` 的 OID 形式改写为 `pg_class.relviewdef` 或
  `pg_class` 子查询，text 名称形式由 UDF 直接从 view catalog 返回。
- `pg_index`/`pg_indexes` 从 `{kind}_index_columns` 声明合成；索引名保存在
  声明条目的 `name` 字段（其他引擎创建的声明没有名字，按
  `<table>_<column>_idx` 报告）。`pg_class` 追加 `relkind='i'` 行并在所属表上
  置 `relhasindex`；`pg_get_indexdef` 按合成 OID 查同一份 catalog。
  `DROP INDEX`/`REINDEX INDEX` 按名字解析，权限仍走表的 DDL 授权。
- 表/列 comment 直接复用已有元数据：表 comment 在
  `table_info.properties.comment`，列 comment 在 Arrow field metadata 的
  `spark_comment`。`pg_class`/`pg_attribute` planner 追加
  `relcomment`/`attcomment`，psql 的 `col_description`/`obj_description`
  探测被改写到这两列；`COMMENT ON TABLE/COLUMN` 通过
  `alter_table_definition` 更新对应字段。view/schema comment 暂无存储。
- psql `\d` 的策略查询会在进入兼容 parser 之前被项目侧改写：去掉 fork
  blacklist 无法处理的 `array(SELECT ...)` 角色展开，并把 `polrelid` 的带引号
  OID 字面量改为整数。psql 因此能正常显示 `Policies:` 段
  （FORCE 时显示 `Policies (forced row security enabled):`）。
- psql `\dp` 的查询同样含 `ARRAY(SELECT ...)`；项目侧改写保留 relation、
  `relacl` 和过滤列，把 Column privileges / Policies 两列置空。psql 因此能
  显示所有显式表级授权（如 `{bob=r/alice}`）；显式 grant option 显示为
  `{bob=r*/alice}`，owner/admin 的隐式权限不带 `*`。`pg_attribute.attacl`
  已经填充显式列授权，但 `\dp` 的 Column privileges 列仍被改写抑制。
- `information_schema.column_privileges` 由 planner 提供：表级 `ro/rw` 展开到
  表的所有列，显式列级 grant 覆盖对应列；`grantee` 为当前用户，`grantor`
  取表 creator（未知时用当前用户），`is_grantable` 按有效表/列 grant 的
  `WITH GRANT OPTION` 返回 `YES`/`NO`。
- `information_schema.table_privileges` 提供表级 `ro/rw` 对应的
  SELECT/INSERT/UPDATE/DELETE/TRUNCATE 行（含 `with_hierarchy = NO`）；只有
  列级 grant 的用户没有 table 级行，`is_grantable` 按对应权限的 grant option
  返回。`role_table_grants` / `role_column_grants` 复用同一批行。
- `information_schema.applicable_roles` 列出当前用户的直接 PostgreSQL 成员关系，
  `enabled_roles` 列出当前 role 及其继承 role；JWT-only 用户没有 PG role 时，
  只返回自身或为空。
- `has_table_privilege` / `has_any_column_privilege` / `has_column_privilege`
  覆盖 stock UDF：表级授权看 `ro/rw`，列级授权看用户列 grant；
  `... WITH GRANT OPTION` 后缀要求对应的 grant option；
  `has_*` 的 user 参数只接受当前 session user，其它用户返回 false。
- `has_database_privilege` 覆盖 stock 的恒 true：`CONNECT` / `TEMP` 要求
  namespace 可读，`CREATE` / `ALL` 要求 namespace 可写；显式传入其他用户
  返回 false。
- 非 `--rbac` 会话仍返回 stock 的“完全访问”语义；`--rbac` 下按 ACL view 解析，
  与查询规划器使用同一份 5s TTL 的视图。

### 10.7 明确限制

- 自定义 PostgreSQL schema 在 `pg.schemas.creator/domain` 记录归属：
  namespace 读者拥有 `USAGE`，只有 schema 创建者或所属 domain 的管理员拥有
  `CREATE`/`DROP`；`public` 继续沿用 namespace 写权限。显式
  `GRANT/REVOKE ON SCHEMA` 未建模。`DROP SCHEMA ... CASCADE`、`ALTER SCHEMA`、
  `COMMENT ON SCHEMA` 返回 `0A000`；`SET search_path` / `SET SCHEMA` 按
  PostgreSQL 语义解析未限定关系名。`SET LOCAL search_path` 暂不支持。
- 第一版不支持策略表达式中的子查询、聚合、窗口、volatile 函数。
- `UPDATE ... RETURNING` / `INSERT ... RETURNING` 已支持：写输入与返回输入分开，
  返回行单独经过 `SELECT` 策略过滤，并按返回列检查列级 `SELECT` 授权；通过写
  `WITH CHECK` 但不满足 `SELECT` 策略的行会写入但不返回。`DELETE ... RETURNING`
  同样经过 `SELECT` 策略。
- 受限表上的 `INSERT ... ON CONFLICT DO UPDATE`：待插入行经过 INSERT
  `WITH CHECK`，匹配行经过 UPDATE `USING` / `WITH CHECK`；冲突查找跳过
  分析器的 SELECT 行策略（否则隐藏行会被误判为新键），由显式 assert 检查
  UPDATE 策略。`DO NOTHING` 允许；`DO NOTHING ... RETURNING` 对每个提议行
  应用 INSERT `WITH CHECK`，返回行经过 SELECT 策略和列级授权，不应用 UPDATE
  策略。CDC / custom-merge 的 legacy 全行 upsert 在调用者受 RLS 约束时仍
  拒绝；调用者具备全局或该域的 RLS bypass 时按 owner/admin 同类放行。
- RLS bypass 按 effective user 判定：`rolsuper` / `rolbypassrls` /
  `base_super_admin_role` 成员为全局 bypass；`domain_user.bypass_rls` 只对
  该 domain 的表生效。它跳过读写的行策略（含 `FORCE`），但不绕过表/列
  ACL，列级直连仍 fail-closed。域级 flag 不出现在 `pg_roles`，审计字段
  `bypass_rls_by` / `bypass_rls_at` 记录授权人和时间；`NOINHERIT`、
  `CONNECTION LIMIT`、`rolconfig` 仍未执行。
- `lakesoul_vector_search_batch` / `lakesoul_vector_search_batch_from_table`
  在 `--rbac` 下通过 `VectorBatchGuard` 要求表级 SELECT，并拒绝受 RLS 约束的
  目标表或 query 源表（`0A000`）；只有列级授权时返回 `42501`。这些函数的
  物理索引 scan 不经过 `RowPolicyRule` / `ColumnPrivilegeRule`；普通
  `ORDER BY vec <-> ...` 仍走逻辑计划，不受影响。
- 策略谓词读取的列不再要求用户的列级 SELECT：`RowPolicyRule` 记录本语句
  策略独占的列（`PolicySession::policy_columns`），`ColumnPrivilegeRule`
  跳过它们；用户显式引用同名策略列时仍会检查。
- catalog 虚拟表只在 `--rbac` 会话安装：非 `--rbac` 会话没有 ACL 数据，
  `pg_policy` 仍是 stock 的空表，`pg_policies` / `relacl` /
  `information_schema.table_privileges` / `column_privileges` 不存在或为空。
- `information_schema.table_privileges` / `column_privileges` / `role_*_grants`
  只反映当前 session user 的有效权限，不展开 role membership；`is_grantable`
  反映该 session user 的有效 grant option，但不区分多个 grantor。
  这些视图也不在 `information_schema.tables` 的列举中（DataFusion 的 info schema
  列表是固定集合），直接查询可用。
- `pg_class.relacl` / `pg_attribute.attacl` 展开显式授权；没有 PostgreSQL role
  的 JWT-only 策略目标在 `polroles` 中使用合成负 OID，无法 join `pg_roles`。
  `psql \dp` 的列权限和策略列仍为空。
- 视图的替换、删除、重命名和 `ALTER VIEW ... AS` 要求视图创建者或视图所在域
  的空间管理员；同域普通读者即使能写 namespace，也不能接管其他用户的视图。
- `ALTER TABLE ... OWNER TO` 支持表和视图；要求当前 owner 或空间管理员执行，
  新 owner 必须是对象所在域的启用用户（`domain_user`），public 域和旧的无
  `domain_user` 目录部署不额外校验。表和视图分别写 `table_info.creator` /
  `pg.views.creator`，旧的 owner 下一条语句起失去 DDL 权限。
- metadata 侧的 `table_snapshot` / `snapshot_commit` / `table_snapshot_tag`
  和 index control plane 表已启用 RLS，按 `lakesoul_table_privilege` 过滤；
  `pg.views` / `pg.schemas` 按 namespace 权限过滤。pg-wire 服务以表 owner
  连接，不受这些策略限制。
- `discard_compressed_file_info` 按 `table_path` 的 ACL 过滤读写；写还要求
  `file_path` 位于该表目录下，防止租户把其他表的文件塞进清理队列。
- `table_acl` / `namespace_acl` 的读策略按表/namespace 可见性过滤，
  `domain_admin` 只显示本域和 public 域；避免普通 metadata 角色跨域枚举授权。
- `CREATE SCHEMA` 记录 creator/domain；`DROP SCHEMA` 要求 namespace 写权限
  以及 schema 创建者或 domain 管理员；在 custom schema 中建对象也要求该归属。
  `public` 继续沿用 namespace 写权限。
- `CREATE DATABASE` 在 `--rbac` 下要求 effective role 的 `CREATEDB` / superuser，
  或 token domain 的 domain admin；namespace 的 `ro/rw` 授权不覆盖建库。
  非 `--rbac` 会话保持原行为。`pg_database.datdba` / `datacl` 尚未映射到
  namespace creator，仍显示 stock 值。
- service-only schema 也启用 RLS：`federation.servers` / `foreign_tables`
  按 domain（public 对象所有人可读），`user_mappings` 只对本人或空间管理员，
  `job.queries` 只对提交者和该 domain 的空间管理员；`ivm.*` 要求对 MV 目标表
  有 `rw`（通过 `ivm.states` 的 `mv` 行映射），`subscription.*` 要求对订阅的
  全部目标表有 `rw`。这些 schema 默认不授予普通角色，RLS 是额外防线。
- Flight SQL 尚未接入；规则已在 pg-wire 侧独立，可迁移复用。

### 10.8 部署与测试

- 升级时先执行 metadata 迁移（`meta_init.sql` 或
  `script/metadata-migrations/V4000001__release_4_1_0.sql`），再重跑
  `script/meta_rbac_init.sql`；存量表默认 RLS 关闭，无需数据迁移。
- 本分支给 `domain_user` 增加 `bypass_rls` / `bypass_rls_by` /
  `bypass_rls_at`。已有 4.1 预发布库如果已经执行过 V4000001，需要单独执行该文件
  里的 `alter table domain_user add column if not exists ...`（或重建测试库），
  再重跑 `meta_rbac_init.sql` 安装新的 bypass 函数。
- `rust/postgres-lakesoul/tests/contracts/rls_contract.rs` 覆盖读策略、
  FORCE/owner、`row_security=off`、permissive/restrictive 角色、列级
  SELECT/INSERT/UPDATE、UPDATE/DELETE 策略、COPY FROM、prepared plan
  在 `ALTER POLICY` 后重规划。
- `lakesoul-metadata/src/rbac.rs` 的单测覆盖 S3 proxy 对 RLS 表的直连拒绝。
- `rls_contract::catalog_compat_contract` 覆盖 `pg_class` RLS 标志、
  `pg_policies` / `pg_policy`、`pg_get_expr`、psql `\d` 原始策略查询
  （经服务端改写后按 relation OID 过滤）以及三个 `has_*` 函数；
  `information_schema.column_privileges` 覆盖表级授权展开、owner 全权限和
  只有列级 grant 的用户；`table_privileges`、`relacl` 以及 psql `\dp` 的
  原始查询也由同一测试覆盖。
- `policy_columns_need_no_column_grant` 覆盖策略读取的列不需要用户列授权，
  以及显式选择策略列仍然被拒绝。
- `on_conflict_do_nothing_contract` 覆盖 RLS 表上的 `DO NOTHING`；
  `do_nothing_under_rls_contract` 覆盖 `DO NOTHING ... RETURNING` 的 INSERT
  `WITH CHECK`、SELECT 策略和冲突行跳过。
- `domain_bypass_rls_contract` 覆盖域管理员授权/撤销、`bypass_rls_by/at`
  审计、CDC legacy upsert 放行和 S3 proxy 直连判断；
  `global_bypass_rls_contract` 覆盖 `base_super_admin_role` 成员的全局 bypass。
