---
sidebar_position: 3
sidebar_label: External files on S3
---

# External files on S3 (`external_file_wrapper`)

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The `external_file_wrapper` foreign-data wrapper exposes an S3 prefix as a
foreign table through a DataFusion `ListingTable`. The table path is a full S3
URL, so the server only holds the S3 connection settings; the sections below
cover its options, reads and appends. See [Foreign tables](index.md) for the
shared DDL and object lifecycle.

```sql
CREATE EXTENSION external_file_wrapper;

CREATE SERVER s3_server
FOREIGN DATA WRAPPER external_file_wrapper
OPTIONS (
  endpoint 'http://rustfs:9000',
  access_key_id 'rustfsadmin',
  secret_access_key 'rustfsadmin',
  virtual_host_style 'false'
);

CREATE FOREIGN TABLE public.events (
  id          bigint,
  event_time  timestamp,
  payload     text
)
SERVER s3_server
OPTIONS (
  path   's3://lakehouse/external/events/',
  format 'parquet'
);
```

`path` must be an absolute `s3://` or `s3a://` URL (`s3a://` is normalized to
`s3://`). A trailing `/` denotes a directory; point it at the directory that directly
contains the data files. A path without a trailing slash denotes a single
object. `format` is `parquet`, `csv` or `json`. It can be
omitted for a single object whose extension is recognized.

Server options are server-level; `CREATE USER MAPPING` options are rejected for
this wrapper. S3-compatible services usually need
`virtual_host_style 'false'` (path-style access). `endpoint`, `access_key_id` (or `ak`), `secret_access_key` (or `sk`), `session_token`,
`region` and `allow_http` are supported.
Credentials are stored in the metadata PostgreSQL; protect that database and
prefer short-lived credentials or an instance/IAM role.

CSV and JSON accept common options:

```sql
CREATE FOREIGN TABLE public.csv_events (
  id bigint,
  name text
)
SERVER s3_server
OPTIONS (
  path        's3://lakehouse/external/csv/',
  format      'csv',
  has_header  'true',
  delimiter   ','
);

CREATE FOREIGN TABLE public.json_events (
  id bigint,
  name text
)
SERVER s3_server
OPTIONS (
  path   's3://lakehouse/external/json/',
  format 'json',          -- newline-delimited JSON by default
  json_array 'false'
);
```

The column list is the schema contract: it is not inferred from the files.
Parquet files may omit declared columns (they are read as NULL) and compatible
types are coerced. CSV columns are read positionally, so the declared order
must match the files; `has_header` only skips the header row. JSON fields are
matched by name. Nested Parquet/JSON types and Hive partition columns are not
supported.

A directory may contain several formats, but each foreign table selects one
`format`/extension; create one foreign table per format. The table accepts
append-only `INSERT INTO`; see [Appending to external
files](#appending-to-external-files).

Foreign scans participate in distributed plans. The scan plan carries the S3
store configuration, including credentials, so each worker registers the store
just before reading; workers do not load federation metadata at startup.
Because credentials are part of the plan payload, use TLS or a trusted network
between the coordinator and workers, and do not log plans at a level that prints
the payload. Coordinator and workers must run a build with the same distributed
protocol version.

Each foreign scan is one distributed task; file-level parallel scanning is not
implemented. The same S3 bucket may be used by several servers, but
the object store registry is keyed by bucket, so two servers pointing at the
same bucket with different credentials overwrite each other. Keep one credential
set per bucket for now.

## Current limits

- A path that resolves to a LakeSoul table subject to RLS or column-only grants
  is refused, including a partition subdirectory or a parent directory that
  contains it. External-file scans bypass the SQL planner and the S3 proxy, so
  never point one at the LakeSoul warehouse for data that must stay behind row
  or column security.
- S3 and S3-compatible stores only; local files and HDFS are not exposed.
- `IMPORT FOREIGN SCHEMA` and `ALTER FOREIGN TABLE` are not implemented; use an
  explicit column list and drop/recreate to change the path or format.
- External files are immutable inputs: there is no snapshot, transaction or
  time travel. Do not overwrite files in place while queries are reading them.
- Empty prefixes are valid and produce an empty table.

## Appending to external files

External-file foreign tables accept `INSERT INTO` as an append-only operation:

```sql
INSERT INTO public.events
SELECT id, event_time, payload FROM local_events;

INSERT INTO public.events VALUES (1, now(), 'raw');
```

The target `path` must be a directory (trailing `/`); inserting into a single
object is rejected. One writer task runs per input partition, and DataFusion's
file sink writes new, uniquely named files under the target directory. A `VALUES`
insert has one input partition and writes one file; a distributed `SELECT` may
write several files.

There is **no transaction, atomicity or rollback**:

- a failed statement may leave files written by tasks that already completed;
- files written by a successful task are visible to readers before the statement
  finishes;
- retrying the statement appends the rows again and can duplicate data;
- no cleanup or compaction is performed.

`INSERT OVERWRITE`, `INSERT ... ON CONFLICT`, `UPDATE`, `DELETE` and
`RETURNING` are not supported. The target format is fixed by the foreign table
(`parquet`, `csv` or `json`); JSON output is newline-delimited. The write plan
carries the same server-level S3 store configuration as a scan, so workers
register the store at execution time. The credentials-in-plan trade-off and the
same-bucket credential limitation described above apply to writes as well.

The target must use an unpartitioned directory; Hive-style partition columns are
not written. An INSERT does not create a LakeSoul commit, so there is no
snapshot, time travel or atomic visibility across the appended files.
