---
sidebar_position: 3.5
---

# COPY

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

PostgreSQL 的 copy 子协议支持双向批量搬运。`COPY ... FROM STDIN` 是导入工具
使用的路径，而不是逐行 `INSERT`；`COPY ... TO STDOUT` 是报表导出和数据搬运工具
使用的导出路径。常见客户端包括 Airbyte、Singer、`psql \copy`、pgjdbc
`CopyManager`、psycopg2 `copy_expert`/`copy_from` 和 psycopg3
`cursor.copy()`。

```sql
COPY orders (id, day, region, amount) FROM STDIN;
```

客户端流式发送数据并结束 copy，服务端返回 `COPY <rows>`。

## 格式

两个方向都支持 TEXT（默认）、CSV 和 binary。ADBC 等 Arrow 客户端默认使用
binary 导出：

```sql
COPY orders FROM STDIN;
COPY orders FROM STDIN WITH (FORMAT csv, HEADER true);
COPY orders FROM STDIN WITH (FORMAT binary);
COPY orders FROM STDIN WITH (FORMAT text, DELIMITER '|', NULL 'NULL');
```

| 选项 | TEXT | CSV | binary |
| --- | --- | --- | --- |
| `FORMAT text` / `csv` / `binary` | 支持 | 支持 | 支持 |
| `DELIMITER` | 单字节，默认 tab | 单字节，默认逗号 | 拒绝（`42601`） |
| `NULL` | 默认 `\N` | 默认未加引号的空字段 | 字段长度 `-1` |
| `HEADER` | 拒绝（`42601`） | 导入时跳过第一条记录；导出时写列名 | 拒绝（`42601`） |
| `QUOTE`、`ESCAPE` | 拒绝（`42601`） | 单字节，默认 `"` | 拒绝（`42601`） |
| `FORCE_NULL` | 拒绝（`42601`） | 列出的列把加引号空字段当作 NULL | 拒绝（`42601`） |
| `ENCODING` | 仅 `UTF8` | 仅 `UTF8` | 仅 `UTF8` |

TEXT 值遵循 PostgreSQL 的 COPY 转义：`\b`、`\f`、`\n`、`\r`、`\t`、`\v`、`\\`、
八进制和 `\x` 序列；分隔符前的反斜杠表示它是数据。单独一行 `\.` 表示数据结束。

CSV 字段可以加引号；引号字段内可以包含分隔符、换行和成对引号；接受 `\r\n` 行
结束符。只有未加引号的空字段是 NULL，因此 `""` 是空字符串，除非该列在
`FORCE_NULL` 列表中。使用自定义 `NULL` 字符串时，内容相同的加引号字段仍然是数据。

binary 导入遵循 PostgreSQL 的 `PGCOPY` 流格式：19 字节头（`PGCOPY\n\xff\r\n\0`、
flags 为 0、扩展长度为 0），随后每行一个 `int16` 字段数，每个字段一个 `int32`
长度加负载，以一个 `int16` 的 `-1` 字段数结束。字段长度为 `-1` 表示 NULL。
任意一段都可以跨 `CopyData` 帧拆分。支持的 binary 值类型为核心标量：
`boolean`、`smallint`、`integer`、`bigint`、`real`、`double precision`、
`numeric`、`text`/`varchar`/`char`、`bytea`、`uuid`、`money`、`date`、`time`、
`timestamp`、`timestamptz`、`json` 和 `jsonb`，以及这些类型的一维数组。元素使用
与标量相同的 binary 布局（包括 `jsonb` 的 version 字节）；多维数组和 pgvector
值以 `0A000` 拒绝。

binary 导出使用相同的 `PGCOPY` 头和 trailer。每行一个 `CopyData`；空结果是一个
头和 `-1` trailer。Arrow 编码器覆盖相同的标量类型以及一维数组、`uuid`、
`json`/`jsonb` 和 `money`；这是 ADBC 默认
`COPY (<query>) TO STDOUT (FORMAT binary)` 读取路径。

列值按目标列的 PostgreSQL 输入规则转换：`boolean`、`smallint`/`integer`/
`bigint`、`real`/`double precision`、`numeric(p,s)`（按列 scale 四舍五入）、
`text`、`varchar(n)`、`char(n)`、`uuid`、`money`、数组、`bytea`（十六进制
`\x...` 或传统转义格式）、`date`、`time(p)`、`timestamp(p)`、`timestamptz(p)`，
以及 `CREATE TABLE` 接受的其他类型。无法解析的值返回 `22P02`
（日期时间返回 `22007`），而不是写入一个不同的值。

## 语义

- 对于原生 LakeSoul 表，一条 `COPY ... FROM STDIN` 要么全部生效，要么全部不生效，其数据随
  所在的扩展查询组或事务块一起发布。重复主键（`23505`）、NOT NULL 违反（`23502`）或格式错误的行
  （`22P02`/`22P04`）不会发布**任何**行，包括失败行之前的行。
- 在 `BEGIN`/`COMMIT` 中，写入 LakeSoul 表的 COPY 与 `INSERT` 一样先 staged，由 `COMMIT`
  发布；`ROLLBACK` 删除它。其他连接在提交前看不到数据。
- 扩展协议的 `COPY ... FROM STDIN` 即使单独发送，也要求目标是可以在事务块中 staged 的
  LakeSoul 表。外部表和外部文件表会以 `0A000` 拒绝，与在显式事务块中相同。在 autocommit 下，
  以 simple query 向它们执行 `COPY` 时，仍遵循[外部表](federation.md)写入自身的语义。
- 不写列清单时，数据流必须按表顺序包含所有列。显式列清单可以省略列：省略的列
  写入 NULL（如果表声明了默认值，则写默认值）。
- 空的 COPY 不写入任何内容，返回 `COPY 0`。
- COPY（任一方向）不能与其他语句共享一个 simple-query batch：batch 在执行前就会
  以 `0A000` 拒绝。
- 客户端可以用 CopyFail 中止；已 staged 的文件被清理，语句返回 `57014`，连接仍可
  继续使用。
- 解码后的行会以有界 batch 流式送入写计划。`CopyDone` 结束上传。对于 LakeSoul 表，
  数据行何时发布取决于 `COPY` 的发送方式。中止 COPY 会取消写并清理已 staged 的文件。
  - autocommit 下的 simple-query `COPY` 在服务端返回 `COPY <rows>` 之前提交。
  - autocommit 下的扩展协议 `COPY` 属于一个隐式事务，由 `CopyDone` 之后的 `Sync` 提交。
    同一组中 `CopyDone` 之后还可以有其他语句。`COPY <rows>` 可能在提交之前到达，组内
    后续语句出错会丢弃这些行。
  - 在显式事务块内，由 `COMMIT` 发布这些行。
- 即使配置了分布式 worker，COPY 的写也只在 coordinator 执行：客户端数据流是进程
  本地的，无法发送到 worker。加载完成后的查询仍会正常使用 worker。
- 超大导入仍建议拆成多条 `COPY`，以便重试并获得多个数据文件，但不再需要靠拆分
  来控制内存。
- 开启 `--rbac` 时，`COPY` 与等价的 `SELECT` / `INSERT` 一样执行行策略和列级
  权限：`COPY ... FROM` 应用 `INSERT` 列检查和 `WITH CHECK` 策略，
  `COPY ... TO` 应用 `SELECT` 列检查和 `USING` 策略。见
  [行级安全与列级权限](row-level-security.md)。
- 导出永远不会卡住服务端。如果 `COPY ... TO` 之后的语句一直不返回，说明导出流
  还活着，见[导出后的下一条语句卡住](#导出后的下一条语句卡住)。

## 导出：COPY TO STDOUT

```sql
COPY orders TO STDOUT;
COPY orders (id, amount) TO STDOUT WITH (FORMAT csv, HEADER true);
COPY orders TO STDOUT WITH (FORMAT binary);
COPY (SELECT id, amount FROM orders WHERE amount > 0 ORDER BY id)
  TO STDOUT WITH (FORMAT csv);
```

服务端逐行流式发送 `CopyData`，最后返回 `COPY <rows>`。

`HEADER` 会与第一行数据一起发送；TEXT/CSV 的零行导出不带表头，binary 的零行
导出是一个头加 trailer。TEXT、CSV 和 binary 使用与导入相同的选项。行来自查询
计划，因此事务块内的表导出能看到本块 staged 的写入，查询导出支持 `ORDER BY`、
过滤和 join。没有 `ORDER BY` 的表导出不保证行顺序。

### 导出后的下一条语句卡住

驱动可能在 `CopyDone` 处就结束 `CopyOutStream`，却把接收 `COPY` 剩余响应的
receiver 留着。随后的 `CommandComplete` 和 `ReadyForQuery` 就排在那里，没人取走。
单看这一点无害，但如果服务端把它们放在另一个读取批次里发出来，下一条语句的响应
就必须排在它们后面，于是一条服务端早已执行完的语句把客户端堵住：

```
COPY   -> CopyDone           流返回 None，receiver 仍然活着
       -> CommandComplete    堆在那个 receiver 里，未被取出
       -> ReadyForQuery
SELECT -> Parse / Execute    响应到不了客户端
       -> stream 被释放      客户端先排空 COPY，然后 SELECT 的响应才到达
```

在同一条连接上发下一条语句之前，先释放这个流：退出 `with` 块、把迭代器读尽，或者
drop 掉它。这是客户端侧的协议记账问题，不是服务端 hang：它既与格式无关，也与
merge 模式无关，而且发作时 `COPY` 本身已经成功。每次导出后复用连接的客户端库
（例如 ADBC 的 binary 结果集）必须先关闭导出。

## 不支持

以下形式会显式拒绝，而不是近似执行：

- `COPY ... TO` 文件或程序，以及 `COPY ... FROM` 文件或程序
- 导入使用 vector 值，以及多维 binary 数组
- `FORMAT binary` 与 TEXT/CSV 专用选项（`DELIMITER`、`NULL`、`HEADER`、
  `QUOTE`、`ESCAPE`）组合
- `FREEZE`、`FORCE_QUOTE`、`FORCE_NOT_NULL`
- 语句文本内嵌数据（`COPY t FROM STDIN; ...`）

## 客户端

| 客户端 | 入口 |
| --- | --- |
| psycopg2 | `cursor.copy_expert(...)`、`cursor.copy_from(...)`；导出用 `copy_expert` |
| psycopg3 | `cursor.copy(...)`，配合 `copy.write` / `copy.write_row` / `copy.read` |
| pgjdbc | `connection.unwrap(PGConnection.class).getCopyAPI().copyIn(...)` / `copyOut(...)` |
| psql | `\copy orders FROM 'orders.csv' ...` / `\copy orders TO 'orders.csv' ...` |
| ADBC PostgreSQL driver | 查询结果默认 binary `COPY`，写入用 `adbc_ingest`；见 [ADBC](integrations/adbc.md) |

```python
with cursor.copy(
    "COPY orders (id, amount) FROM STDIN WITH (FORMAT csv)"
) as copy:
    copy.write("1,42.00\n")
    copy.write("2,7.50\n")

with cursor.copy(
    "COPY orders (id, amount) TO STDOUT WITH (FORMAT csv)"
) as copy:
    for chunk in copy:
        print(chunk)
```
