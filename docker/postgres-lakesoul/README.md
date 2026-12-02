# PostgreSQL wire endpoint image

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

The release workflow publishes this image to GHCR as
`ghcr.io/lakesoul-io/lakesoul`:

- release builds: the Rust workspace version and `latest`;
- development builds: `dev-<short-sha>` and `dev-latest`.

The image contains only `postgres-lakesoul`. It connects to an external
metadata PostgreSQL and needs a warehouse prefix. Run it on the same Docker
network as the metadata database:

```bash
docker run -d --name lakesoul-endpoint --network lakesoul \
  -p 127.0.0.1:5433:5433 \
  -e LAKESOUL_PG_URL='jdbc:postgresql://lakesoul-pg:5432/lakesoul_test?stringtype=unspecified' \
  -e LAKESOUL_PG_USERNAME=lakesoul_test \
  -e LAKESOUL_PG_PASSWORD=lakesoul_test \
  -v "$PWD/warehouse:/warehouse" \
  ghcr.io/lakesoul-io/lakesoul:latest \
  --bind 0.0.0.0 --port 5433 --warehouse-prefix file:///warehouse

psql "postgresql://lakesoul_test:lakesoul_test@127.0.0.1:5433/default"
```

`LAKESOUL_PG_URL` is a JDBC URL for the metadata database. The endpoint
executes locally unless workers are configured; see the
[PostgreSQL quick start](https://lakesoul-io.github.io/docs/get-started/quickstart-postgres)
for the metadata setup, object-storage configuration, and troubleshooting.
