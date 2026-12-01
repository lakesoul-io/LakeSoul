#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run the real ADBC PostgreSQL driver. The test covers the default binary
# COPY read path, binary COPY ingest modes, arrays/uuid/jsonb ingest, catalog
# metadata, transaction rollback and the extended-result read fallback.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$DIR/../versions.env"

export ADBC_PG_DSN="postgresql://$PGUSER:$PGPASSWORD@$PGHOST:$PGPORT/$PGDATABASE?sslmode=require"

cleanup() {
  psql -q -c 'DROP TABLE IF EXISTS "adbc_read_types", "adbc_created", \
    "adbc_append", "adbc_replace", "adbc_create_append", "adbc_rollback", \
    "adbc_array_types"' >/dev/null 2>&1 || true
}
trap cleanup EXIT

if command -v uv >/dev/null 2>&1; then
  uv run --with-requirements "$DIR/requirements.txt" -- python "$DIR/test.py"
else
  python3 -c 'import adbc_driver_postgresql, pyarrow, psycopg2' || {
    echo "install $DIR/requirements.txt or put uv on PATH" >&2
    exit 1
  }
  python3 "$DIR/test.py"
fi
