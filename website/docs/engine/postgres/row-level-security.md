---
sidebar_position: 10
sidebar_label: Row-level security
---

# Row-level security and column privileges

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` layers PostgreSQL row-level security (RLS) and column-level
privileges on top of the domain isolation and table ACLs described in
[Authentication and permissions](authentication.md).

- A **row policy** filters which rows a statement can see or write. Policies are
  stored per table and combine with `OR` (permissive) and `AND` (restrictive).
- A **column privilege** narrows the commands a user may run on individual
  columns of a table that they can already see.

Table ACLs and policies are keyed by namespace, PostgreSQL schema and table
name. `public.t` and `marts.t` therefore have independent grants, policies and
`information_schema` rows.

Both features need a client identity, so the server must run with
`--jwt-auth --rbac`. Without `--rbac`, `GRANT` / `REVOKE` and `CREATE POLICY`
are refused with `0A000`, and every visible table stays fully accessible.
Existing tables start with RLS disabled and no column grants; nothing changes
until an owner or space administrator enables RLS or grants a column.

## Permissions at a glance

Three layers decide what a statement can do:

1. **Table ACL** — `ro`, `rw` or no grant. It decides whether the table is
   visible and whether the user may write it. See
   [Table ACL](authentication.md#table-acl).
2. **Column privileges** — optional grants that narrow, or add to, the table
   ACL for individual commands and columns.
3. **Row policies** — filters and checks applied to the rows a statement
   actually reads or writes.

The following principals are useful to keep apart:

| Principal | Table and column access | Row policies |
| --- | --- | --- |
| Table owner | Full table and column access; may run DDL | Bypassed unless the table is `FORCE` |
| Space administrator | Read/write every table in the table's domain; may run DDL and manage grants | Bypassed |
| Global RLS bypass (`rolsuper`, `rolbypassrls`, or a `base_super_admin_role` member) | Only the table and column privileges they hold | Bypassed on every table |
| Domain-scoped bypass (`ALTER USER ... BYPASSRLS`) | Only the table and column privileges they hold | Bypassed on tables in that domain |
| Ordinary user | Only the table and column privileges they hold | Applied |

`FORCE ROW LEVEL SECURITY` makes the owner subject to the table's policies, but
an explicit bypass still wins. A global or domain-scoped bypass only skips row
policies: it does not grant table access and does not skip column checks. A
writer still needs table-level `rw` (or the column grants a statement requires).

A space administrator grants the domain-scoped bypass with
`ALTER USER <user> BYPASSRLS` / `NOBYPASSRLS` for a user in their domain. The
global bypass comes from the real PostgreSQL role (`rolsuper`, `rolbypassrls`)
or membership in `base_super_admin_role`; it is managed at the cluster level.
`SET ROLE` / `RESET ROLE` switch the effective user, so the effective role's
attributes decide the bypass.

`NOINHERIT`, `CONNECTION LIMIT` and per-role `rolconfig` are still visible in
`pg_roles` but are not enforced.

## Quick start

As the table owner, in a `--rbac` connection:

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

-- bob may read the key, tenant and policy columns and update the tenant,
-- nothing else.
GRANT SELECT (id, tenant, archived), UPDATE (tenant) ON documents TO bob;
```

As `bob`:

```sql
SELECT id, tenant FROM documents;   -- allowed, and filtered by the policies
SELECT body FROM documents;         -- 42501, column "body"
UPDATE documents SET tenant = 'team_a' WHERE id = 1;  -- allowed
INSERT INTO documents (id, tenant) VALUES (2, 'team_a'); -- 42501, INSERT needs a column grant
```

The rest of this page explains the policy model, the checks each statement
runs, column grants, catalog behavior and the direct-access boundary.

## Row-level security

### Enable and force

```sql
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE documents FORCE ROW LEVEL SECURITY;
ALTER TABLE documents NO FORCE ROW LEVEL SECURITY;
ALTER TABLE documents DISABLE ROW LEVEL SECURITY;
```

Only the table owner or a space administrator of the table's domain may run
these statements. They commit immediately and, like other DDL, are refused
inside an explicit transaction block.

`FORCE` makes the owner subject to the table's policies too. A space
administrator and an explicit global or domain-scoped bypass still skip them;
see [Permissions at a glance](#permissions-at-a-glance).

### Policies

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

The accepted shape is PostgreSQL's:

```text
CREATE POLICY name ON table
  [ AS PERMISSIVE | AS RESTRICTIVE ]
  [ FOR ALL | SELECT | INSERT | UPDATE | DELETE ]
  [ TO role [, ...] ]
  [ USING ( expression ) ]
  [ WITH CHECK ( expression ) ]
```

- The default is `PERMISSIVE` and `FOR ALL`.
- `TO` accepts user names in the table's domain, a quoted `"domain.user"`
  identifier for a user in another domain, and `PUBLIC`. The default
  `TO PUBLIC` means every user that can see the table.
- `ALTER POLICY name ON table [RENAME TO ...] [TO ...] [USING (...)]
  [WITH CHECK (...)]` and `DROP POLICY [IF EXISTS] name ON table` work the same
  way. Policy DDL requires `--rbac` and is refused inside a transaction block.

Evaluation follows PostgreSQL:

| Rule | Effect |
| --- | --- |
| At least one matching permissive policy | Rows must satisfy `OR` over all permissive policies |
| No matching permissive policy | No rows pass; the table denies every command |
| Restrictive policies | Additional `AND` conditions on top of the permissive result |
| `WITH CHECK` omitted | Falls back to `USING`, and to `true` when both are omitted |

### What each statement checks

| Statement | `USING` policies read rows | `WITH CHECK` policies validate new rows |
| --- | --- | --- |
| `SELECT` | `SELECT` + `ALL` | — |
| `INSERT` / `COPY ... FROM` | — | `INSERT` + `ALL` |
| `UPDATE` | `UPDATE` + `ALL`; also `SELECT` when the statement reads the target (a `WHERE`, `RETURNING` or an assignment that reads the old row) | `UPDATE` + `ALL` |
| `DELETE` | `DELETE` + `ALL`; also `SELECT` when there is a `WHERE` or `RETURNING` | — |

For an ordinary table, `INSERT ... ON CONFLICT DO UPDATE` is supported on a
table subject to RLS: the proposed rows pass the `INSERT` `WITH CHECK`
policies, a matched row must pass the `UPDATE` `USING` and `WITH CHECK`
policies, and a row that fails either returns `42501`. `DO NOTHING` is also
supported: it needs no `SELECT` or `UPDATE` policy, the proposed rows still
pass the `INSERT` `WITH CHECK` policies, and a conflicting row is skipped.
`DO NOTHING ... RETURNING` returns only the rows that were inserted.

A CDC table is different. `ON CONFLICT DO UPDATE` there accepts only one SQL
shape: the `INSERT` supplies every column and `SET` assigns every non-key
column to its `EXCLUDED` value. This full-row form does not read the old row,
so the planner cannot evaluate the `UPDATE` `USING` policy or the `WITH CHECK`
policy against the old and merged rows. It is therefore a trusted-writer
operation: only the table owner, a space administrator, or a user with a
global or domain-scoped RLS bypass may use it. An ordinary writer subject to
RLS and holding table-level write access receives `0A000`; a column-only writer
is refused earlier with `42501`. `DO NOTHING` is still allowed; `DO NOTHING ... RETURNING`
is not supported on a CDC table. The same full-row rule, including the
`DO NOTHING ... RETURNING` restriction, applies to a table with a custom merge
operator. If an ordinary writer on a CDC table needs to modify existing rows,
it can use `UPDATE` for those rows plus `INSERT ... ON CONFLICT DO NOTHING` for
new keys, accepting the race between the two statements.

`INSERT ... RETURNING` and `UPDATE ... RETURNING` are allowed; the write itself
is still governed by the command policies, and the returned rows are filtered
by the `SELECT` policies and require `SELECT` on every returned column.
`DELETE ... RETURNING` passes through the `SELECT` policies too.

:::caution[Primary key conflicts can reveal hidden rows]

Primary key checks include rows that `SELECT` policies hide from the writer.
If the proposed row passes `INSERT` checks but conflicts with a hidden row,
a plain `INSERT` reports `23505` (duplicate key). With `ON CONFLICT DO NOTHING`,
the affected row count can reveal that the key already exists, even though
the writer cannot read the conflicting row.

If IDs are unique within each tenant, use a composite primary key such as
`(tenant_id, id)` and enforce the writer's tenant with `WITH CHECK` on
`INSERT` and `UPDATE`. This keeps the same ID in different tenants from
causing a conflict.

:::

### Policy expressions

A policy expression is a boolean SQL expression over the table's own columns
and functions:

```sql
USING (tenant = current_setting('lakesoul.current_domain'))
USING (owner = current_user AND deleted_at IS NULL)
```

`current_user` / `session_user` and `current_setting('lakesoul.current_domain')`
are available. The expression is evaluated for the connection's identity, not
for the table owner.

The first version accepts only scalar expressions. These are rejected when the
policy is created or altered:

- subqueries (`EXISTS`, `IN (SELECT ...)`, scalar subqueries)
- aggregates, window functions and grouping sets
- set-returning functions and lambdas
- volatile functions
- parameters and references to other tables

### `row_security`

The PostgreSQL GUC is supported per session:

```sql
SET row_security = on;
SET row_security = off;
RESET row_security;
```

- `on` (the default) evaluates policies.
- `off` is allowed only when no policy would be applied to the statement, for
  example because the caller owns the table and the table is not `FORCE`, or
  because the caller has a global or domain-scoped RLS bypass. When a policy
  *would* apply, the statement is refused with `42501` instead of silently
  returning unfiltered rows, matching PostgreSQL.
- `force` is not accepted; `FORCE` is a table property.
- `SET LOCAL row_security` lasts until the transaction block ends. `ROLLBACK`
  undoes a plain `SET row_security` made in the block.

`row_security` only controls RLS. Table-level and column-level privileges are
always enforced.

### Planning and ACL refresh

Policies are part of the connection's five-second ACL view. When a policy is
created, changed or dropped by another connection, prepared statements on this
connection are replanned before they execute; a cached plan cannot keep
returning rows that a new policy hides. The creating connection sees its own
policy immediately.

A view's plan is rebuilt when the connection's ACL version changes. Enabling
RLS or altering a policy after a view was first loaded therefore takes effect
on the next statement; a long-lived connection does not keep the old
predicate.

## Column privileges

Column grants overlay the table-level `ro` / `rw` grant:

```sql
GRANT SELECT (id, tenant), UPDATE (tenant) ON documents TO bob;
REVOKE UPDATE (tenant) ON documents FROM bob;

GRANT INSERT (id, tenant, body) ON documents TO alice;
```

`GRANT SELECT (column)`, `GRANT INSERT (column)` and `GRANT UPDATE (column)`
are accepted; `DELETE` and `TRUNCATE` have no column form in PostgreSQL and are
not accepted with a column list. Each column grant may carry
`WITH GRANT OPTION`, which lets the holder delegate that column privilege.
`GRANTED BY`, `AS GRANTOR` and `CURRENT GRANTS` are refused.

The effective privilege for a column and command is:

| Table grant | Column grant | Effective |
| --- | --- | --- |
| `rw` | — | Every column, every command |
| `ro` | — | Every column, `SELECT` |
| `ro` + explicit column grant | The named columns | The table default, with the named columns added for their command |
| No table grant | `SELECT (a)`, `INSERT (b)`, … | Only the named columns and commands |

A same-domain user has an implicit `ro` grant on other users' tables. An
explicit column grant to that user, or a domain-level `GRANT ... TO PUBLIC`
with columns, **replaces** that implicit default: after
`GRANT SELECT (body) ON documents TO PUBLIC`, same-domain users can read
`body` but no longer the other columns, unless they hold a table-level grant.

Enforcement uses the columns a statement actually references:

| Statement | Checked columns |
| --- | --- |
| `SELECT` | Projection, `WHERE`, `JOIN`, `ORDER BY`, `GROUP BY` — every column the scan reads. `SELECT count(*)` only needs some read access |
| `UPDATE` | Assigned columns need `UPDATE`; columns read by `WHERE`, `RETURNING` or an assignment need `SELECT` |
| `INSERT` / `COPY ... FROM` | Target columns need `INSERT` |
| `DELETE` | Columns read by `WHERE` / `RETURNING` need `SELECT`; no column-level `DELETE` |
| `TRUNCATE` | Table-level `rw`; a column-only grant is not enough |

The conflict-aware `INSERT ... ON CONFLICT DO UPDATE` path currently requires
table-level `rw`; a writer holding only column grants gets `42501` rather than
a partial-column upsert. Plain `INSERT` and `UPDATE` follow the column checks
above.

A denied column returns `42501` with the column name:

```text
ERROR:  permission denied for table documents (column "body")
```

`INSERT ... RETURNING` and `UPDATE ... RETURNING` require `SELECT` on every
returned column. `RETURNING *` therefore needs every column, while
`RETURNING id` only needs `id`; a missing column is `42501`. The returned rows
are then filtered by the `SELECT` policies, so a row the caller cannot see is
written but not returned.

## Catalog compatibility

The connection's catalog reflects its own ACL view:

| Object | Support |
| --- | --- |
| `pg_class.relrowsecurity` / `relforcerowsecurity` | The table's RLS flags, per connection |
| `pg_class.relacl` | Explicit table grants as an `aclitem[]`-style text value, plus the session user's implicit entry when no explicit row applies |
| `pg_attribute.attacl` | Explicit column grants for each attribute; NULL when the column has none |
| `pg_policy` | One row per policy: `polname`, `polrelid` (the `pg_class` OID), `polcmd`, `polpermissive`, `polroles` (`oid[]`), `polqual`, `polwithcheck` |
| `pg_policies` | The text view (`schemaname`, `tablename`, `policyname`, `permissive`, `roles` (`name[]`), `cmd`, `qual`, `with_check`) |
| `pg_get_expr(polqual, polrelid)` | Returns the stored policy text |
| `has_table_privilege` / `has_any_column_privilege` / `has_column_privilege` | Evaluated against the session's grants and columns |
| `information_schema.table_privileges` | One row per table-level privilege the session user holds |
| `information_schema.column_privileges` | One row per column privilege the session user holds |
| `information_schema.role_table_grants` / `role_column_grants` | The same rows as `table_privileges` / `column_privileges` |
| `information_schema.applicable_roles` | Direct PostgreSQL memberships of the current user |
| `information_schema.enabled_roles` | The current role and the roles it inherits |

`pg_class` ACL/RLS rows and `pg_policy.polrelid` are matched by
`(nspname, relname)`: `public.t` and `marts.t` do not share ACL/RLS state even
though they have the same relation name.

`psql \d <table>` shows the policies:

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

`information_schema.column_privileges` expands a table-level grant to every
column of the relation and lists explicit column grants for their columns.
`information_schema.table_privileges` lists table-level grants only. In this
implementation `grantee` is the session user, `grantor` is the table creator
(or the session user when unknown), and `is_grantable` is `YES` when the
effective grant carries `WITH GRANT OPTION` (the owner and space
administrators always hold it). These virtual tables are not listed in
`information_schema.tables`.

The `has_*_privilege` functions answer only for the session user; an explicit
other-user argument returns `false`. `has_schema_privilege` requires namespace
read for `USAGE` and reports `CREATE` from schema ownership, a domain
administrator, or an explicit `GRANT CREATE ON SCHEMA` (once a schema has
explicit grants, `USAGE` likewise comes from explicit rows, with the
namespace privilege as the cap).
`has_database_privilege` maps `CONNECT` and `TEMP` to namespace read and
`CREATE` to namespace write, reporting the explicit `GRANT`/`REVOKE ON
DATABASE` namespace ACL or the implicit same-domain default. Use
`has_schema_privilege(schema, 'USAGE'|'CREATE')` to check the current user's
access to a schema.

`psql \dp` reads `pg_class.relacl` and shows every explicit table grant; when
no explicit row applies to the session user it falls back to the implicit
entry. For example `{bob=r/alice}`; a grant option appears as a star after the
privilege, for example `{bob=r*/alice}`. `pg_attribute.attacl` carries the
explicit column grants, but psql's Column privileges column is still suppressed
by the compatibility rewrite, so query `pg_attribute.attacl` directly. The
Policies column of `\dp` is suppressed as well; use `pg_policy` or `\d`.

`pg_policy.polroles` is an `oid[]` (`PUBLIC` is OID 0); a policy target that
has no PostgreSQL role (a JWT-only user) gets a stable synthetic negative OID.
`pg_policies.roles` returns the target names as `name[]`.

## Direct file access

RLS and column filtering are enforced by the SQL engine. A client that reads
the table's Parquet files directly with Spark, Flink, Python or a plain S3
client bypasses both. For any deployment that uses these features:

- Route object-store traffic through the LakeSoul S3 proxy, which rejects
  direct access to a table that is subject to RLS or has column-only grants
  (`PERMISSION_DENIED`, asking the client to use the SQL gateway).
- The proxy also checks a `CopyObject` source for read access, and a list
  request must stay under a table the caller can read or under the tenant's
  own scratch/checkpoint/files prefixes; a bucket or namespace root list is
  refused.
- Path checks compare the object key rather than the literal URL, so `s3://`,
  `s3a://` and `file:///` spellings of the same object reach the same table
  ACL; a trailing slash or a partition subdirectory does not evade the check.
- The owner (before `FORCE`) and space administrators remain allowed to read
  the files directly **while they act in the table's domain**. A cross-domain
  owner or administrator is an ordinary granted reader and stays restricted.
  A global RLS bypass applies in every domain; a domain-scoped bypass applies
  only in that domain. A column-only grant is still refused for direct access,
  with or without a bypass.

Without the proxy in front of the bucket, a user with object-store credentials
can read every row and column of a restricted table. Foreign tables over
external S3 files are checked against the same rule when they are created and
when they are resolved; a path that is the table root, a partition below it or
a parent directory containing it is refused.

## Limitations

- RLS and column privileges require `--rbac`. The catalog views (`pg_policy`,
  `pg_policies`, `information_schema.table_privileges`,
  `information_schema.column_privileges`) are installed only in that mode;
  without it those relations do not exist (except the stock empty `pg_policy`)
  and `relacl` is always NULL.
- Policy DDL and column grants only apply to LakeSoul tables. Foreign tables
  and views keep the federation / table-owner rules and cannot carry a policy
  or a column grant here.
- `ALTER TABLE ... ENABLE ROW LEVEL SECURITY` cannot be combined with other
  `ALTER TABLE` actions in one statement.
- `lakesoul_vector_search_batch` and
  `lakesoul_vector_search_batch_from_table` require table-level `SELECT` and
  are refused with `0A000` on a table subject to RLS, because their physical
  index scan cannot apply row policies; a caller who bypasses RLS and holds
  table-level `SELECT` is allowed. A column-only grant is refused (`42501`).
  The ordinary `ORDER BY vector_distance(...)` path keeps the normal row and
  column checks.
- Policy expressions cannot contain subqueries, aggregates, window functions,
  set-returning functions or volatile functions.
- `row_security = force` is not accepted; use `ALTER TABLE ... FORCE ROW LEVEL
  SECURITY`.
- Flight SQL does not yet apply these rules; the pg-wire server is the only
  enforced SQL endpoint. Object storage must still be protected by the S3
  proxy.

## Next

- [Authentication and permissions](authentication.md)
- [Workspace and RBAC](../../operations/workspace-and-rbac.md)
- [Compatibility](compatibility.md)
