---
sidebar_position: 4
sidebar_label: Iceberg (read-only)
---

# Read-only Iceberg tables (`iceberg_fdw`)

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The `iceberg_fdw` foreign-data wrapper exposes Apache Iceberg tables as
read-only foreign tables through either an FS/Hadoop-style warehouse layout or
an Iceberg REST catalog. The server configures the catalog and storage; the
foreign table names its namespace and table. See [Foreign tables](index.md) for
the shared DDL and object lifecycle; this page covers the FS and REST catalogs,
distributed reads and limits.

```sql
CREATE EXTENSION iceberg_fdw;

CREATE SERVER iceberg_warehouse
FOREIGN DATA WRAPPER iceberg_fdw
OPTIONS (
  catalog_type 'fs',
  warehouse    's3://lakehouse/iceberg-warehouse',
  endpoint     'http://rustfs:9000',
  access_key_id 'rustfsadmin',
  secret_access_key 'rustfsadmin',
  region       'us-east-1',
  virtual_host_style 'false'
);

CREATE FOREIGN TABLE public.orders (
  id          bigint,
  name        text,
  amount      numeric(20,4)
)
SERVER iceberg_warehouse
OPTIONS (
  namespace  'analytics',
  table_name 'orders'
);
```

`catalog_type` defaults to `fs`.

For `catalog_type 'fs'`, the table directory is `<warehouse>/<namespace>/<table>`
(a multi-level `namespace` such as `analytics.prod` maps to `analytics/prod`),
and metadata lives in its `metadata/` subdirectory. For every scan the endpoint
discovers the newest metadata file by reading `metadata/version-hint.text` (when
present) or by listing `metadata/` and selecting the highest version among
`vN.metadata.json` and `<version>-<uuid>.metadata.json` files, including their
`.gz.metadata.json` compressed forms. New snapshots published by other engines
are therefore visible on the next query. The `warehouse` option accepts an
absolute `s3://`, `s3a://` or `file:///` URL. `metadata_location` is not a table
option.

For `catalog_type 'rest'`, the server points at an Iceberg REST catalog and the
endpoint loads table metadata from it on each lookup:

```sql
CREATE SERVER iceberg_rest
FOREIGN DATA WRAPPER iceberg_fdw
OPTIONS (
  catalog_type 'rest',
  uri         'http://iceberg-rest:8181',
  warehouse   's3://lakehouse/iceberg-warehouse',
  token       '...',       -- or credential 'client-id:client-secret'
  endpoint    'http://rustfs:9000',
  access_key_id 'rustfsadmin',
  secret_access_key 'rustfsadmin',
  region      'us-east-1',
  virtual_host_style 'false'
);
```

`uri` is required and accepts `http://` or `https://`; `warehouse` is optional
and passed to the catalog. REST catalog properties are passed through as
`token`, `credential`, `rest.auth.type`, `oauth2-server-uri`, `scope`,
`audience`, `resource`, `prefix`, `rest-page-size`,
`rest-table-cache.max-entries`, `rest-table-cache.expire-after-write-ms`, and
`header.*` entries. A configured `token` is sent as a bearer token; otherwise
`credential` is exchanged at the OAuth2 token endpoint. REST catalog locations
are chosen by the catalog, not derived from a warehouse path.

Storage options use the same names as `external_file_wrapper`: `endpoint`,
`access_key_id` (or `ak`), `secret_access_key` (or `sk`), `session_token`,
`region`, `virtual_host_style` and `allow_http`. They are mapped to Iceberg
`FileIO` properties (`s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key`,
`s3.session-token`, `s3.region`, `s3.path-style-access`). Server-level
credentials are required; `CREATE USER MAPPING ... OPTIONS (...)` is rejected
for `iceberg_fdw` servers. For the `fs` catalog, the coordinator must be able to
list the metadata directory (or read `version-hint.text` and its metadata file);
for the `rest` catalog, it must be able to reach the REST endpoint and the data
files.

The declared foreign-table column list is the type contract. It must match the
Iceberg table's current schema by column name, order and compatible Arrow type
(nullability and Arrow field metadata are ignored); a mismatch fails provider
resolution. Schema evolution requires dropping and recreating the foreign
table. Custom `write.metadata.path` locations are not followed for the `fs`
catalog; the standard `<table_dir>/metadata` layout is assumed.

## Distributed reads

Iceberg scans are distributed plans. The coordinator reads the catalog metadata
and manifests (from the FS warehouse layout or the REST catalog), then sends
file tasks to workers; the scan plan carries the Iceberg `FileIO` storage
properties, including credentials, so workers read data files directly without
accessing the warehouse metadata directory, the REST catalog, or federation
metadata. Query projection, filters and limits are pushed into the scan where
the Iceberg reader can apply them. Because credentials are part of the plan
payload, use TLS or a trusted network between the coordinator and workers, and
do not log plans at a level that prints the payload. All coordinator and worker
processes must run the same build with the same distributed protocol version.

## Current limits

- Read-only: `INSERT`, `UPDATE`, `DELETE`, `MERGE` and Iceberg table DDL are not
  supported; the provider rejects inserts explicitly.
- SQL/Hive/Glue catalogs and `metadata_location` fixed-snapshot tables are not
  implemented; `fs` and REST catalogs are available.
- REST catalog requests are made by the coordinator; workers do not contact the
  REST catalog. The table's resolved `FileIO` properties travel in scan plans
  as described above.
- Each scan reads one metadata version (the newest discovered at planning
  time); two Iceberg tables in one query do not share a snapshot.
- The foreign table's declared schema must match the Iceberg schema exactly;
  column subsetting or type coercion is not supported.
- `IMPORT FOREIGN SCHEMA` is not implemented for `iceberg_fdw`.
