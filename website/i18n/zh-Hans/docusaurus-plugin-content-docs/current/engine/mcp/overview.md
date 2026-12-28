---
sidebar_position: 1
sidebar_label: 概览
---

# LakeSoul MCP 服务

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul MCP 服务是 `lakesoul-agents/` 目录下的独立 [FastMCP](https://gofastmcp.com/)
服务。该目录是 LakeSoul 面向 Agent 的能力的统一入口：MCP 服务是当前组件，后续还会
在这里加入面向 semantic layer 的 REST API（指标、语义、血缘等）。

MCP 服务通过 PostgreSQL 协议入口提供 LakeSoul 4.0 的能力，让 AI Agent 可以查看
catalog、执行 SQL、进行向量检索、执行增量 SQL、管理订阅以及查询联邦表。服务同时
附带一组通用的 Agent Skills。

## 提供的能力

| 能力 | 工具 | 说明 |
| --- | --- | --- |
| 上下文与 catalog | `lakesoul_whoami`、namespaces、tables、表描述、带标签的快照 | 使用调用者所在 workspace 和权限 |
| SQL | `lakesoul_query`、`lakesoul_explain`、`lakesoul_execute` | 读查询使用 `READ ONLY` 事务；DDL 需要管理员并二次确认 |
| 向量检索 | `lakesoul_vector_search`、向量索引查看/创建/重建/删除 | 兼容 pgvector 的 L2、IP 和 cosine SQL |
| 增量 SQL | `lakesoul_run_incremental_sql` | 在同一连接上开启 `lakesoul.ivm.enabled = on` 后执行单条 `INSERT ... SELECT` |
| 订阅 | 列出、查看、创建、启用、停用、删除 PostgreSQL/MySQL 订阅 | 状态来自 `lakesoul_subscriptions()` 和 `lakesoul_subscription_tables()` |
| FDW | foreign server、user mapping、foreign table | 使用 `adbc_fdw`；driver 需要在 LakeSoul 侧安装 |

完整工具和参数见 [MCP 工具](tools.md)。

### 当前版本不包含

- 用户、角色、`GRANT` 和 `REVOKE` 管理。
- 内置调度、持久化任务、服务账号或 Airflow 集成。
- 多集群路由；服务只连接一个配置好的 pgwire endpoint。
- 增量游标查询；LakeSoul 目前还没有暴露该接口。
- 向量索引完整构建/覆盖状态；目前只通过 `pg_indexes` 返回索引声明。
- Embedding 生成或 RAG 编排。

## 架构

```text
Agent + Skills
      │  HTTP + Authorization: Bearer <LakeSoul JWT>
      ▼
LakeSoul MCP 服务（FastMCP）
      │  校验 JWT、按 role 过滤工具、高风险操作确认、审计
      │  TLS + 调用者 JWT 作为 pgwire 凭据
      ▼
LakeSoul pgwire endpoint（--jwt-auth --rbac）
      │
      ▼
元数据 PostgreSQL + 对象存储
```

MCP 服务不保存用户和密码。每个请求都以 JWT 中的用户身份执行，LakeSoul 的
workspace RBAC、table ACL 和行级安全仍然是最终权限边界。

## 前置条件

- 使用 `--jwt-auth --rbac` 并启用 TLS 启动的 LakeSoul pgwire endpoint。
- 通过现有 LakeSoul 管理流程创建用户和 workspace 角色。
- 运行服务需要 Python 3.11 或更高版本和 `uv`。
- 可选：
  - endpoint 设置 `LAKESOUL_ALLOW_INDEX_DDL=1`，允许通过 SQL 执行非 dry-run 的向量索引删除。
  - 使用订阅时需要订阅执行进程/runner（见[订阅](../postgres/subscription.md)）。
  - 使用 FDW 时在 LakeSoul endpoint 和 worker 上安装对应 ADBC driver。

## 鉴权与角色

MCP 服务接受请求头 `Authorization: Bearer` 中的 LakeSoul HS256 JWT，claim 为：

```json
{
  "sub": "alice",
  "group": "team_a",
  "role": "readwrite",
  "exp": 1790000000
}
```

- `sub` 是 LakeSoul 用户名。
- `group` 是 LakeSoul workspace/domain，用于选择 workspace；工具参数中没有 workspace。
- `role` 是 `admin`、`readwrite` 或 `readonly`。缺失或非法时按 `readonly` 处理。
- `exp` 必填。

`role` 决定 MCP 工具是否可见以及是否可调用：

| 角色 | 能力 |
| --- | --- |
| `readonly` | 目录查询、只读 SQL、EXPLAIN、向量检索、订阅状态、foreign server 列表 |
| `readwrite` | `readonly` 能力，加上通过 `lakesoul_execute` 执行 DML 以及执行增量 SQL |
| `admin` | 全部工具，包括 DDL、向量索引管理、订阅生命周期和 FDW 管理 |

`role` 只是 MCP 服务的门禁，不能替代 LakeSoul 授权。`readonly` token 不能调用写工具；
`admin` token 对应的 LakeSoul 用户如果没有某张表的权限，仍然会收到 LakeSoul 的权限错误。

可以使用现有 LakeSoul token 命令签发带角色的令牌：

```bash
lakesoul token --user alice --group team_a --role readwrite --ttl 1h
```

`--role` 默认是 `readonly`。LakeSoul pgwire 会忽略 `role` claim，自己的 RBAC 和 ACL
校验仍然对每条语句生效。JWT 签名和 pgwire 细节见
[认证与权限](../postgres/authentication.md)。

JWT 只用于 MCP 服务到 pgwire 的服务端连接，不要把 JWT 粘贴到对话中，也不要期望
MCP 服务把它返回。

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `LAKESOUL_JWT_SECRET` | 设置 `LAKESOUL_PG_USERNAME` / `LAKESOUL_PG_PASSWORD` 时自动派生 | 校验 LakeSoul JWT 的 HS256 密钥 |
| `LAKESOUL_PG_HOST` | `127.0.0.1` | LakeSoul pgwire 地址 |
| `LAKESOUL_PG_PORT` | `5432` | LakeSoul pgwire 端口 |
| `LAKESOUL_PG_DB` | `default` | 连接使用的 LakeSoul namespace/database |
| `LAKESOUL_PG_SSLMODE` | `require` | libpq SSL 模式 |
| `LAKESOUL_PG_CONNECT_TIMEOUT` | `10` | 连接超时（秒） |
| `LAKESOUL_PG_STATEMENT_TIMEOUT_MS` | `30000` | 默认语句超时 |
| `LAKESOUL_MCP_CONFIRM_SECRET` | 从 JWT 密钥派生 | 确认令牌的 HMAC 密钥 |
| `LAKESOUL_MCP_CONFIRM_TTL_SECONDS` | `300` | 确认令牌有效期 |
| `LAKESOUL_MCP_QUERY_DEFAULT_LIMIT` | `200` | 查询默认行数上限 |
| `LAKESOUL_MCP_QUERY_MAX_LIMIT` | `2000` | 查询最大行数上限 |
| `LAKESOUL_MCP_VECTOR_MAX_TOP_K` | `1000` | 向量检索最大 `top_k` |
| `LAKESOUL_MCP_HOST` | `127.0.0.1` | MCP HTTP 监听地址 |
| `LAKESOUL_MCP_PORT` | `8000` | MCP HTTP 监听端口 |
| `LAKESOUL_MCP_PATH` | `/mcp` | MCP HTTP 路径 |
| `LAKESOUL_MCP_SKILLS_DIR` | 包内或仓库的 `skills` 目录 | 通过 MCP 提供的 skills 目录 |
| `LAKESOUL_MCP_SKILLS_RELOAD` | `false` | 每次请求重新扫描 skills（开发用） |

LakeSoul 的 JWT 签名密钥由元数据凭据派生：

```text
md5("!@" + LAKESOUL_PG_USERNAME + "#" + LAKESOUL_PG_PASSWORD + "&*")
```

如果没有设置 `LAKESOUL_JWT_SECRET`，MCP 服务会用 `LAKESOUL_PG_USERNAME` 和
`LAKESOUL_PG_PASSWORD` 计算同样的值。由于校验 HS256 token 需要共享签名密钥，和
其他 LakeSoul 服务一样，MCP 服务应部署在受信任的安全域中。

## 安装和运行

```bash
cd lakesoul-agents
uv sync --extra dev

export LAKESOUL_JWT_SECRET='<the LakeSoul signing secret>'
export LAKESOUL_PG_HOST=127.0.0.1
export LAKESOUL_PG_PORT=5432
export LAKESOUL_PG_DB=default

uv run lakesoul-mcp
```

默认监听 `http://127.0.0.1:8000/mcp`。可以用 `--host`、`--port`、`--path` 或对应
环境变量覆盖。

## 连接 MCP 客户端

在客户端中配置 MCP 服务 URL 和 LakeSoul JWT bearer token。不同客户端的配置格式
不同，关键字段如下：

```json
{
  "type": "http",
  "url": "http://127.0.0.1:8000/mcp",
  "headers": {
    "Authorization": "Bearer ${LAKESOUL_JWT}"
  }
}
```

客户端需要支持 HTTP MCP 传输并允许自定义 `Authorization` 请求头。不要把长期有效的
管理员 token 写进共享配置；为 Agent 按需的角色签发短期 token。

连接后的调用顺序示例：

1. 调用 `lakesoul_whoami` 确认当前用户、workspace、角色和令牌有效期。
2. 用 `lakesoul_list_tables` 和 `lakesoul_describe_table` 了解 catalog。
3. 用 `lakesoul_query` 执行只读查询，或根据任务选择 [MCP 工具](tools.md) 中的领域工具。

## 两阶段确认

DDL、破坏性和管理类工具第一次调用会返回：

```json
{
  "status": "confirmation_required",
  "tool": "lakesoul_drop_subscription",
  "preview": {"sql": "DROP SUBSCRIPTION \"users_from_app\"", "warning": "..."},
  "confirmation_token": "...",
  "expires_at": 1790000300
}
```

向用户展示预览，获得明确同意后，用完全相同的参数再次调用同一工具，并把返回的
token 放进 `confirm_token` 参数。确认令牌绑定用户、workspace、工具名和参数摘要，
在配置的 TTL 后过期，且只能使用一次。该机制不依赖客户端的 elicitation 支持。

## 凭据处理

订阅和 FDW 需要源端凭据：

- `lakesoul_create_subscription` 接收连接串。
- `lakesoul_create_foreign_server` 接收 `uri` 和可选 options。
- `lakesoul_create_user_mapping` 接收用户名和密码。

这些值只在当前调用中传给服务端。MCP 服务不持久化它们，预览、错误和审计记录都会
脱敏。用户可以选择在对话中提供，或从本地配置文件读取；无论哪种方式，都不要在
总结中复述这些值。

LakeSoul 自己会把订阅定义和 FDW user mapping 持久化到元数据 PostgreSQL 中，请为
该数据库配置适当的访问控制。

## 审计日志

每次工具调用都会在 `lakesoul_mcp.audit` logger 上输出一条结构化记录：

```json
{
  "event": "lakesoul_mcp_tool_call",
  "tool": "lakesoul_query",
  "sub": "alice",
  "group": "team_a",
  "role": "readonly",
  "status": "ok",
  "duration_ms": 12.4
}
```

工具参数、返回结果、JWT 和凭据不会写入审计日志。

## Skills

通用 Agent Skills 位于 `lakesoul-agents/skills/`，同时也会通过 MCP 直接提供：

| Skill | 用途 |
| --- | --- |
| `lakesoul` | 入口：检查身份并选择工作流 |
| `lakesoul-query` | catalog 探索、只读 SQL、EXPLAIN、DML 和表 DDL |
| `lakesoul-vector` | 向量检索、调优、索引创建/重建/删除 |
| `lakesoul-incremental-sql` | 增量 `INSERT ... SELECT` 执行及限制说明 |
| `lakesoul-subscription` | 订阅创建、状态/lag 解读和生命周期 |
| `lakesoul-fdw` | ADBC foreign server、mapping 和 foreign table |

### Skills over MCP

MCP 服务通过 MCP Skills extension（FastMCP 4.2+）发布同一套 skills。支持
skills-over-MCP 的客户端（例如当前 MCP 集成已暴露该扩展的 Claude Code、Codex 和
OpenCode）可以通过 `skills/list` 发现 skills，并从 `skill://lakesoul/SKILL.md`
这样的 resource URI 读取内容。辅助文件只在 Agent 真正读取时下载，并由客户端按
manifest 校验。

这些客户端不需要在本地安装 skill，只需按上文配置 MCP 服务 URL 和 JWT。每个 skill
仍然是 `lakesoul-agents/skills/` 下带通用 `SKILL.md` 的目录，暂时不支持
skills-over-MCP 的客户端可以继续用各自的本地 skill 发现机制安装这些目录。MCP URL
和 JWT 属于客户端的 MCP 服务配置，不放在 skills 中。

服务默认从安装包或仓库中解析 skills 目录；`LAKESOUL_MCP_SKILLS_DIR` 可以指向其他
目录，`LAKESOUL_MCP_SKILLS_RELOAD=true` 可在开发时每次请求重新扫描。构建出的 wheel
会包含默认 skills。

可以用下面的命令检查服务是否发布了 skills：

```bash
fastmcp list http://127.0.0.1:8000/mcp --skills --auth "$LAKESOUL_JWT"
```

## 延伸阅读

- [MCP 工具](tools.md)
- [PostgreSQL 前端](../postgres/overview.md)
- [订阅](../postgres/subscription.md)
- [向量检索](../vector-search/quickstart.md)
- [增量 SQL](../incremental-sql/overview.md)
- [Foreign table](../postgres/federation.md)
