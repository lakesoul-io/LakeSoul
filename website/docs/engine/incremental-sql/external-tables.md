---
sidebar_position: 5
---

# External tables as dimensions

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

A foreign table — an ADBC endpoint or an `external_file_wrapper` S3 prefix —
can take part in an incremental view as a dimension. The fact side stays a
normal keyed LakeSoul table; the dimension side is read at refresh time.

```sql
SET lakesoul.ivm.enabled = on;

INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

The foreign table is the **right side of a `LEFT JOIN`** and nothing else: it
cannot be a view's only source, a derived step's source, the left side, an
inner/right/full join, or a Tier-2 fallback source. A statement of another
shape is rejected instead of being registered as a view that cannot refresh.

## Semantics

The external side has no LakeSoul snapshot, partition version or changelog, so
the view follows a processing-time lookup contract:

- the view refreshes when its keyed LakeSoul sources change; each refresh reads
  the foreign table's **current** content for the affected join keys;
- a change in the foreign table alone does not trigger a refresh and does not
  retract or update existing rows — only fact rows refreshed afterwards see the
  new value;
- a rebuild reconciles every row against the current foreign content. The
  definition is the statement, so a changed statement (or a fresh view) rebuilds
  automatically; drop and recreate the view to force it otherwise.

The refresh reads the external rows in one key-filtered scan, and falls back to
reading the whole foreign table for a bulk fact change. Keep the join key
indexed on the remote side (or a sorted/partitioned column for external files)
so the lookup stays cheap.

## Target keying

If the foreign table declares `OPTIONS (primary_key 'id')` and the join keys
are exactly that key, the view output is keyed by the fact row alone:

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

The target table then has the view's columns and the fact primary key.

Without a declared key (a foreign table with no `primary_key`, or a join on a
non-unique column), one fact row may match several foreign rows, so the view
materializes a per-match identity column `__ivm_ext_id` and the target's
primary key must include it:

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

The exact column list and key are reported by the error when the target does not
match. For `external_file_wrapper` tables, `primary_key` is a read-side
uniqueness declaration and does not change the listing options.

## Credentials and identity

The view definition stores the foreign table's database and local name, its
declared schema and its non-secret identity — never credentials. A background
refresh has no connection user, so it re-opens the foreign table with the
definition creator's rights (the `PUBLIC` mapping applies when the creator has
none). This is definer-rights access: grant the foreign server only what the
view's data needs. `--no-federation` leaves foreign tables unresolved, so
incremental views over them fail to refresh.

With `--rbac`, the defining statement must first see the foreign table through
the connection's domain and ACL rules, like any other relation. After that the
refresh uses the definition creator's server access; revoking it makes later
refreshes fail. Row-level security does not apply to foreign tables.

## Permissions

An incremental view over a foreign table follows the same permission rules as
any other incremental view; see [Permissions](consistency-and-limits.md#permissions-under-rbac).
The foreign table itself is resolved by the definition creator, not by the
connection that runs the maintenance statement.

## Limits

- Only the dimension side of a `LEFT JOIN` is supported. Inner, right and full
  external joins, external sources in derived steps and external sources in a
  chain are not.
- The external table is not watched: changes there never schedule a refresh or
  retract rows by themselves.
- The external side has no row-level security; policies apply to LakeSoul
  tables only.

## Next

- [Supported queries](supported-queries.md)
- [Consistency and limits](consistency-and-limits.md)
