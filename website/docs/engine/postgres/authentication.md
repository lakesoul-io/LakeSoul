---
sidebar_position: 9
---

# Authentication and Permissions

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The `lakesoul pg_endpoint` command serves the PostgreSQL wire protocol. This
page covers the server's own authentication and authorization: how to start the
server, how a client connects with a LakeSoul token, and how domain isolation,
table-level `GRANT` / `REVOKE` and `CREATE USER` behave.

The tenant model behind these controls — what a domain is, who the metadata
super administrator is, and how to create domains and workspace administrators
— is described in [Workspace and RBAC](../../operations/workspace-and-rbac.md).
A new deployment should set up domains and administrators there first.

## Concepts

**Domain (workspace).** The tenant boundary. Every namespace, table, partition
and snapshot belongs to exactly one domain, and a connection cannot see the
objects of another domain.

**Space administrator (`domain_admin`).** A user who manages one domain:
creates tables, reads and writes every table in the domain, and grants table
access. A space administrator cannot create another space administrator.

**Ordinary user.** A domain member without an administrator role. The user can
create tables in existing namespaces, is read-only on other users' tables by
default, and can be granted additional table access.

**Metadata super administrator.** The PostgreSQL account that owns the LakeSoul
metadata database and runs the setup scripts. It is not a client account; its
credentials must not be given to users.

**`public` / `lake-public`.** Shared domains visible to every connection.

## Start the server

The server reads the same metadata connection settings as the other LakeSoul
services:

```sh
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test

lakesoul pg_endpoint --bind 0.0.0.0 --port 5432 \
  --warehouse-prefix file:///data/lakesoul/warehouse
```

In this default mode the startup `user` is trusted and every connection sees
every namespace and table. Three flags add authentication and tenant isolation:

| Flag | Environment | Meaning |
| --- | --- | --- |
| `--jwt-auth` | `LAKESOUL_PG_JWT_AUTH` | Ask every connection for a cleartext password and accept only a LakeSoul JWT; pair with `--require-tls` |
| `--rbac` | `LAKESOUL_PG_RBAC` | Confine each connection to the domain in its token's `group`; requires `--jwt-auth` |
| `--rbac-domain` | `LAKESOUL_PG_RBAC_DOMAIN` | Fix the domain a shared cluster writes in; requires `--rbac` |

TLS is configured separately, with `--tls-cert`/`--tls-key`; see [TLS](#tls).

Require a token:

```sh
lakesoul pg_endpoint ... --jwt-auth
```

Require a token and isolate tenants:

```sh
lakesoul pg_endpoint ... --jwt-auth --rbac
```

Pin the write domain of a shared cluster:

```sh
lakesoul pg_endpoint ... --jwt-auth --rbac --rbac-domain team_a
```

## TLS

The server can terminate TLS itself. Both a PEM certificate chain and a PEM
PKCS#8 private key are required:

```sh
lakesoul pg_endpoint ... \
  --tls-cert /etc/lakesoul/tls/server.crt \
  --tls-key  /etc/lakesoul/tls/server.key \
  --require-tls
```

| Flag | Environment | Meaning |
| --- | --- | --- |
| `--tls-cert` | `LAKESOUL_PG_TLS_CERT` | PEM certificate chain |
| `--tls-key` | `LAKESOUL_PG_TLS_KEY` | PEM PKCS#8 private key |
| `--require-tls` | `LAKESOUL_PG_REQUIRE_TLS` | Refuse clients that do not negotiate TLS (`FATAL 28000`) |

- The certificate and key must be given together. The key must be PKCS#8
  (`openssl pkcs8 -topk8 -nocrypt`); a missing file, a non-PKCS#8 key or a
  mismatched pair stops the process at start-up. Once TLS is configured the
  server never falls back to cleartext.
- Without `--require-tls` the listener offers TLS but still accepts plaintext
  clients, like PostgreSQL `ssl = on` without a `hostssl` rule. With it, only a
  completed TLS handshake reaches authentication; the client sees
  `FATAL 28000`.
- Use `sslmode=require` to encrypt without validating the certificate, or
  `sslmode=verify-full` to validate the chain and host name. JDBC takes
  `?sslmode=require` or `?sslmode=verify-full`.
- A certificate or key change takes effect on restart; certificates are loaded
  once at start-up.
- `--jwt-auth` sends the token as a cleartext password. Run it with
  `--require-tls` unless a TLS proxy already terminates the connection; the
  server logs a warning when JWT authentication is enabled without TLS.
- The server does not request client certificates (`with_no_client_auth`).

## The token

The token is the one the Flight server and the S3 proxy accept: HS256, signed
with the metadata client secret, claims `{sub, group, exp}`, plus an optional
`role` claim (`admin`, `readwrite` or `readonly`) used by MCP gateways.
LakeSoul pgwire ignores the extra `role` claim.

- `sub` must equal the connection's `user`; a token issued to another user is
  refused.
- `group` is the LakeSoul domain the connection acts in, enforced only with
  `--rbac`.
- `exp` is a Unix timestamp; the validator also accepts a token for 60 seconds
  past it.

The signing secret is not a configuration item. It is derived from the metadata
credentials, the same way every LakeSoul service derives it:

```
secret = md5("!@" + LAKESOUL_PG_USERNAME + "#" + LAKESOUL_PG_PASSWORD + "&*")
```

Mint a token on the machine that holds those settings:

```sh
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test

lakesoul token --user alice --group team_a --role readwrite --ttl 1h
```

`token` prints only the token. In an RBAC deployment it reads the
`domain_user` directory first and refuses to sign a token for a user that no
domain administrator created; a metadata database without that table keeps the
legacy offline behaviour. `--ttl` takes a number with an optional unit, `s`,
`m`, `h` or `d` (`90`, `15m`, `1h`, `7d`); seconds when the unit is omitted.
`--role` sets the workspace role claim (`admin`, `readwrite` or `readonly`,
default `readonly`); it is meant for MCP gateways and does not change what
pgwire itself authorizes.

## Connect

```sh
PGPASSWORD=$(lakesoul token --user alice --group team_a --ttl 1h) \
  psql -h 127.0.0.1 -p 5432 -U alice -d default
```

Drivers use the same field: the token is the password of the connection. With
libpq it is `PGPASSWORD` or `password=…` in the connection string; with JDBC it
is the `password` property. The `user` must be the token's `sub`.

## What a refused connection sees

A connection without a token, with a malformed or wrongly signed one, with an
expired one, or with a token for another user is `FATAL 28P01` and is closed.
The client is never told which of those happened. The server logs the reason
and counts it:

| Log `reason` | Cause |
| --- | --- |
| `missing_token` | Empty password |
| `invalid_token` | Malformed, wrongly signed, or missing a claim |
| `expired` | `exp` has passed (beyond the 60 second leeway) |
| `user_mismatch` | The token was issued to another user |
| `unknown_user` | The user is absent or disabled in the RBAC user directory |

The counter is `lakesoul_auth_failures_total{reason}`, exposed on
`--metrics-addr`. The server also logs `token authentication failed` with the
peer address and the detail; the client only sees the generic password failure.

No session is built and no connection slot is taken before the token is
accepted.

## Domain isolation

With `--rbac`, the token's `group` becomes the connection's domain. The rule is
the one `script/meta_rbac_init.sql` applies to the JVM engines, without role
inheritance: a token carries exactly one group.

A connection sees its own domain plus `public` and `lake-public`. A table-level
ACL may also grant read-only access across a domain boundary; without a grant
the table does not exist for it. Ownership and space-admin rights are identities
in the object's own domain: they do not carry into a connection acting in
another domain, even when the same user created or administers that object:

| Path | Behaviour |
| --- | --- |
| Connecting to another domain's namespace | Startup fails with `database "…" does not exist`; a table grant makes the namespace visible read-only |
| `SELECT` / `COPY TO` on another domain's granted table | Allowed; without a grant the table is `42P01` |
| `INSERT` / `UPDATE` / `COPY FROM` on a read-only table | `42501` |
| `ALTER` / `DROP` outside owner/space admin | `42501` |
| `pg_class`, `pg_tables`, `pg_database` | Only visible objects are listed |
| `CREATE TABLE` | The table's domain is the cluster write domain (`--rbac-domain` or the token group); `creator` is the connecting user |
| Detached jobs | Run in and are stored with the submitter's domain |
| Subscriptions, IVM-maintained `INSERT ... SELECT` | Refused with `42501`; they write past the domain filter |

The token's domain is fixed at startup and `SET` / `RESET` cannot change it. A
shared cluster's write domain is fixed by `--rbac-domain`; clients from other
domains may read granted tables but cannot write or create private tables.

## Table ACL

Domain isolation is the outer boundary. Inside a domain, each table has an
owner and optional grants:

- The creator (`table_info.creator`) owns the table and can read, write, alter
  and drop it.
- A space administrator of the table's domain can read and write every table.
- Other users in the same domain are **read-only by default**.
- A cross-domain user sees nothing until the owner or a space administrator
  grants `ro`; cross-domain write grants are refused.
- An explicit `none` grant hides a table from a same-domain user.
- Tables whose domain is `public` or `lake-public` are fully open and ignore
  table ACLs.

New tables use owner-rw / same-domain-ro. The metadata-side ACL objects and
policies, including the one-off `script/migrate_acl.sql` upgrade for existing
tables, are installed when multi-tenancy is enabled; see
[Workspace and RBAC](../../operations/workspace-and-rbac.md#enable-multi-tenancy).

The server accepts a table-, column-, schema- and database-level subset of
PostgreSQL `GRANT` / `REVOKE`:

```sql
GRANT SELECT ON t TO bob;
GRANT INSERT, UPDATE ON t TO bob;
GRANT SELECT ON t TO bob WITH GRANT OPTION; -- bob may delegate SELECT
GRANT SELECT ON t TO team_b.carol;          -- cross-domain: read-only
GRANT SELECT ON ALL TABLES IN SCHEMA public TO bob;
REVOKE INSERT ON t FROM bob;
REVOKE GRANT OPTION FOR SELECT ON t FROM bob CASCADE;
REVOKE ALL ON t FROM bob;
GRANT USAGE, CREATE ON SCHEMA marts TO bob;
GRANT CONNECT ON DATABASE default TO bob;
GRANT CREATE ON DATABASE default TO bob;
```

- `GRANT`/`REVOKE ON SCHEMA` accepts `USAGE`, `CREATE` and `ALL` with
  `WITH GRANT OPTION`, `CASCADE`/`RESTRICT` and the same grantor chain as
  tables; `public` takes no schema ACL. See
  [Catalog and schemas](catalog.md#schema-ddl).
- `GRANT`/`REVOKE ON DATABASE` maps onto the namespace ACL:
  `CONNECT`/`TEMPORARY` map to `ro`, `CREATE`/`ALL` map to `rw` (the same
  mapping `has_database_privilege` reports). Only the namespace owner or a
  domain administrator can grant, grantees must be in the database's own
  domain, the current connection's database is the only target, and
  `WITH GRANT OPTION` is refused. Because a same-domain user's implicit
  namespace privilege is `rw`, granting only `CONNECT` makes the namespace
  read-only; `REVOKE CONNECT`/`ALL` stores an explicit `none`. Public-domain
  namespaces are open and take no ACL.

- `SELECT` maps to `ro`; `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` and `ALL`
  map to `rw`. A write grant implies read access.
- A bare grantee stays in the table's domain. `domain.user` is a LakeSoul
  extension for a cross-domain **read-only** grant; `ALL` or a write privilege
  across domains is refused.
- `PUBLIC` writes the domain-wide grant (`grantee_kind = 'domain'`).
  `REVOKE ALL ... FROM PUBLIC` makes the table private to its owner and space
  administrators.
- `REVOKE` of a write privilege leaves `ro`; revoking read/all hides the table
  from a same-domain user with an explicit `none`.
- The owner or a space administrator may grant. A holder of the same privilege
  with `WITH GRANT OPTION` may also grant it, and may revoke only grants it
  issued itself; the owner and space administrators may revoke any grant. A
  hidden table is `42P01`; a visible table the user neither owns nor holds a
  grant option on is `42501`; public tables take no ACL.
- Grantee names are stored as written. RBAC deployments also keep a global
  `lakesoul_user` / `domain_user` directory used by `CREATE USER` and token
  validation; a grant can still be created before that user first connects.
- `ON ALL TABLES IN SCHEMA public` covers the tables of the current database
  (workspace) only.
- `CREATE DATABASE` is a cluster-level operation: under `--rbac` it requires
  the `CREATEDB` role attribute (or superuser) or a space administrator of the
  token's domain, not a namespace `ro/rw` grant. `has_database_privilege`
  follows the namespace ACL instead of the stock always-true answer.
- `GRANT` / `REVOKE` commit immediately and are refused inside a transaction
  block, like DDL. They take effect at once for the current connection and
  within the five-second ACL cache for other sessions and the S3 proxy. When a
  refresh changes visibility, prepared statements on that connection are
  replanned before execution, so a revoke cannot be bypassed by an old plan.
- Role membership is exposed under `--rbac`: `pg_roles` and
  `pg_auth_members` come from the metadata PostgreSQL catalog with real OIDs,
  `psql \du` reports `memberof`, and `GRANT <role> TO <user>` /
  `REVOKE <role> FROM <user>` change real PostgreSQL memberships. A domain
  administrator may manage `<domain>` and `<domain>_users`. A table or column
  grant to a non-login role applies to its members through `pg_has_role`.
  `SET ROLE` / `RESET ROLE` switch `current_user` for ACLs, policies and
  catalog visibility (session-level only, refused inside a transaction);
  `session_user` stays the token user. `WITH GRANT OPTION` lets the holder
  delegate the same privilege: the grant records the effective user as its
  grantor, `has_table_privilege(..., 'SELECT WITH GRANT OPTION')` and
  `information_schema.*_privileges.is_grantable` report it, and
  `REVOKE GRANT OPTION FOR` removes only the option. A plain `REVOKE` and a
  grant-option revoke cascade to grants issued by the grantee with `CASCADE`;
  the default `RESTRICT` returns `2BP01` while dependent grants exist.
  `CREATE ROLE` for non-login group roles is not implemented; grants and
  `SET ROLE` accept roles that already exist in the metadata PostgreSQL
  catalog. Column privileges and row-level security are supported, including
  `psql \d` / `\dp`; see
  [Row-level security and column privileges](row-level-security.md).

## Creating users

A space administrator can create ordinary users in their own domain. The
server creates a real PostgreSQL login role, grants `<domain>` and
`<domain>_users`, and records the user in the directory used by token issuance
and `--rbac` connections. It never grants `<domain>_admins`, so a space
administrator cannot create another space administrator.

```sql
CREATE USER alice WITH PASSWORD 'secret';
CREATE USER IF NOT EXISTS alice WITH PASSWORD 'secret';
```

- `PASSWORD` is mandatory and must be a string literal; no password is
  generated.
- `IF NOT EXISTS` on an existing LakeSoul-managed role only adds the caller's
  domain membership; its password is not changed. An existing unmanaged role is
  refused.
- `public` and `lake-public` are not valid targets for a tenant administrator.
- To create another space administrator, the metadata super administrator runs
  `script/meta_rbac_add_user.sql` with `is_admin=true`, as described in
  [Workspace and RBAC](../../operations/workspace-and-rbac.md#create-a-workspace-administrator).
- `ALTER USER <name> NOLOGIN|LOGIN` disables or re-enables the user in the
  caller's domain. It changes `domain_user.disabled`, not the global
  PostgreSQL role, so the user can still belong to other domains. A new
  connection stops within the five-second directory cache; existing
  connections are not closed.
- `ALTER USER <name> BYPASSRLS|NOBYPASSRLS` grants or revokes a domain-scoped
  RLS bypass in the caller's domain. It is recorded in
  `domain_user.bypass_rls_by` / `bypass_rls_at` and is not the global
  PostgreSQL role attribute. A global bypass comes from a real
  `rolsuper`/`rolbypassrls` role or membership in `base_super_admin_role`;
  neither bypasses table or column privileges.
- `ALTER USER ... PASSWORD` and `VALID UNTIL` are not supported through
  pg-wire; password changes do not affect token authentication. A metadata
  administrator can set the role attributes directly. `NOLOGIN` and
  `VALID UNTIL` on a real PostgreSQL role are enforced for new `--rbac`
  connections.
- `DROP USER` is refused with `0A000`; use `ALTER USER ... NOLOGIN`. The
  global role may own tables or belong to other domains.

The pg-wire metadata account needs `CREATEROLE` and ADMIN OPTION on the domain
roles. The token command reads the same directory, so the account used to mint
tokens needs `SELECT` on `domain_user`. Tokens for the new user can be issued
immediately after `CREATE USER`.

## Federation ACL

Federation servers and foreign tables follow the same domain default as
LakeSoul tables: same-domain users can read, `public` objects are readable by
every domain, and only the creator or a space administrator can write.
`CREATE SERVER` makes the caller its owner; `CREATE FOREIGN TABLE` requires
write access to the server and to the current namespace; server/foreign-table
DDL, user mappings and DML are creator/space-admin operations. Foreign tables
outside the domain are invisible, including in `pg_class` and
`information_schema`.

`--rbac` stores a domain on every detached job, in `job.queries.domain`, and the
`job_key` unique index includes the domain.

## Token lifetime

The server checks the token once, during the handshake. An established
connection stays usable after its token expires; there is no re-authentication
and no way to revoke a token before `exp`. Consequences:

- A long-lived connection keeps working indefinitely, whatever the TTL was.
- A new connection — including the one a pool opens to replace a recycled
  physical connection — is refused once the token it was configured with has
  expired.
- There is no revocation list. `exp` is the only way a token stops working.
  Rotating the metadata password rotates the signing secret and invalidates
  every token for every LakeSoul service at once; the server reads the secret at
  startup, so it must be restarted to use a new one.

For a process that outlives one token, mint a token per physical connection
instead of once at startup (a wrapper around the driver's password source), or
keep `--ttl` longer than the process lives. Otherwise a connection pool fails
intermittently with `28P01` once the boot-time token expires: idle pooled
connections still work while new ones cannot authenticate.

## Security notes

- The token travels as a cleartext password. Terminate TLS in front of the
  server, or configure `--tls-cert`/`--tls-key` with `--require-tls` (the
  server can terminate TLS itself).
- HS256 is a shared secret: any service that can read the metadata credentials
  can mint a token for any user and group. Domain isolation is therefore as
  strong as the weakest component holding those credentials.
- `public` and `lake-public` objects are visible to every connection, and (as
  under the JVM engines' row-level security) writable.
- `NOLOGIN` and `VALID UNTIL` are enforced for new `--rbac` connections.
  `BYPASSRLS` is enforced: `rolsuper`, `rolbypassrls` and
  `base_super_admin_role` membership bypass row policies globally, and
  `ALTER USER ... BYPASSRLS` grants a domain-scoped bypass. `NOINHERIT`,
  `CONNECTION LIMIT` and per-role `rolconfig` are still not enforced; do not
  rely on them for access control yet.

## Next

- [Workspace and RBAC](../../operations/workspace-and-rbac.md)
- [Operations](operations.md)
- [Detached queries](detached-queries.md)
- [Federation](federation.md)
