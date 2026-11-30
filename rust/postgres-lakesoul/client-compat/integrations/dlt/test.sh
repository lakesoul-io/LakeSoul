#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run a real dlt pipeline. The pipeline covers append (INSERT and CSV/COPY)
# and replace (dlt's default strategy); merge is not claimed because it needs
# MERGE INTO and staging/temporary tables.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$DIR/../versions.env"

TABLE="dlt_events_$(python3 - <<'PY'
import uuid
print(uuid.uuid4().hex[:12])
PY
)"
PIPELINES_DIR=$(mktemp -d "${CLIENT_COMPAT_WAREHOUSE:-${TMPDIR:-/tmp}}/dlt-pipelines.XXXXXX")
export DLT_PG_DSN="postgresql://$PGUSER:$PGPASSWORD@$PGHOST:$PGPORT/$PGDATABASE?sslmode=require"
export DLT_TABLE="$TABLE"
export DLT_PIPELINES_DIR="$PIPELINES_DIR"

cleanup() {
  psql -q -c "DROP TABLE IF EXISTS \"$TABLE\", \"_dlt_loads\", \"_dlt_version\", \"_dlt_pipeline_state\"" >/dev/null 2>&1 || true
  rm -rf "$PIPELINES_DIR"
}
trap cleanup EXIT

# dlt keeps its bookkeeping tables in the public schema. A previous failed
# run may have left metadata pointing at a deleted warehouse, so start clean.
psql -q -c 'DROP TABLE IF EXISTS "_dlt_loads", "_dlt_version", "_dlt_pipeline_state"' >/dev/null 2>&1 || true

if command -v uv >/dev/null 2>&1; then
  uv run --with-requirements "$DIR/requirements.txt" -- \
    python "$DIR/pipeline.py"
else
  python3 -c 'import dlt, psycopg2' || {
    echo "install $DIR/requirements.txt or put uv on PATH" >&2
    exit 1
  }
  python3 "$DIR/pipeline.py"
fi
