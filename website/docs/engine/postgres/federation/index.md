---
slug: /engine/postgres/federation
sidebar_position: 1
sidebar_label: Overview
---

# PostgreSQL foreign tables

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul's PostgreSQL front end can register tables that live outside the
LakeSoul catalog as **foreign tables** in the current LakeSoul namespace.
Queries can read a foreign table on its own or join it with local LakeSoul
tables in one DataFusion plan; some wrappers also accept writes. The endpoint
stores servers, user mappings and foreign tables in the metadata PostgreSQL's
`federation` schema.

## Foreign-data wrappers

| Wrapper | Extension | Access | Page |
| --- | --- | --- | --- |
| ADBC | `adbc_fdw` (`postgres_fdw` is a compatibility alias) | read and `INSERT` (append or key-based upsert) | [ADBC foreign tables](adbc.md) |
| S3 external files | `external_file_wrapper` | read and append-only `INSERT` | [External files on S3](external-files.md) |
| Apache Iceberg | `iceberg_fdw` | read-only (`fs` warehouse or REST catalog) | [Read-only Iceberg tables](iceberg.md) |

- **ADBC** reaches another database through an [ADBC](https://arrow.apache.org/adbc/)
  driver. The query plan carries only a server key; credentials stay in metadata
  and are resolved by the coordinator or a worker.
- **External files** expose an S3 prefix through a DataFusion `ListingTable`
  (`parquet`, `csv` or `json`). Scan and write plans carry the S3 connection
  configuration, including credentials.
- **Iceberg** exposes an FS/Hadoop-layout warehouse or an Iceberg REST catalog.
  It is strictly read-only; scans are distributed using Iceberg file tasks and
  carry the resolved `FileIO` properties (including credentials).

## Shared DDL and lifecycle

Foreign tables are created in the `public` schema. The supported DDL is
`CREATE/DROP EXTENSION`, `CREATE/DROP SERVER ... FOREIGN DATA WRAPPER ...`,
`CREATE/DROP USER MAPPING` and `CREATE/DROP FOREIGN TABLE`. `IMPORT FOREIGN
SCHEMA`, `ALTER SERVER`, `ALTER FOREIGN TABLE`, `GRANT` and FDW catalog views
are not implemented.

```sql
DROP FOREIGN TABLE public.remote_users;
DROP USER MAPPING FOR CURRENT_USER SERVER app_source;
DROP SERVER app_source CASCADE;
```

Dropping a server without `CASCADE` is refused while foreign tables depend on
it. `DROP FOREIGN TABLE` removes only the local metadata; the remote table or
data files are never dropped.

Each wrapper's server options decide whether credentials live in a user mapping
or on the server. ADBC supports user mappings and forwards driver options.
`external_file_wrapper` and `iceberg_fdw` use server-level credentials and
reject `CREATE USER MAPPING ... OPTIONS (...)`; their plans carry credentials
to workers (see each wrapper page for the trust-boundary note). All wrappers
take the foreign table's declared column list as their schema contract; a
source type that the endpoint cannot represent needs an explicit cast or a
compatible declared column.

## Incremental views

A foreign table can be the dimension side of an incremental view:

```sql
INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

The accepted shape, processing-time lookup semantics, target keying and
credentials are documented in
[External tables as dimensions](../../incremental-sql/external-tables.md); see
the wrapper pages for their DDL and behavior.
