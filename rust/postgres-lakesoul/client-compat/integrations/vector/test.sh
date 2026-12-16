#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run the real vector binary with its postgres sink. The sink emits
# `INSERT INTO t SELECT * FROM jsonb_populate_recordset(NULL::t, $1)`, which
# the wire front end rewrites into a VALUES source. Version 0.62 has no
# `on_conflict` option, so this baseline covers append and batch boundaries;
# the DO NOTHING/DO UPDATE shapes stay in the psycopg baseline.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$DIR/../versions.env"
source "$DIR/../download.sh"

CACHE=${CLIENT_COMPAT_CACHE:-"$HOME/.cache/lakesoul-client-compat"}
VECTOR_BIN=${VECTOR_BIN:-"$CACHE/vector-$VECTOR_VERSION/bin/vector"}
ARCHIVE="$CACHE/vector-$VECTOR_VERSION.tar.gz"
URL="https://github.com/vectordotdev/vector/releases/download/v$VECTOR_VERSION/vector-$VECTOR_VERSION-x86_64-unknown-linux-gnu.tar.gz"
TABLE=vector_events
CFG=$(mktemp)

stop_vector() {
  if [[ -n "${VECTOR_PID:-}" ]] && kill -0 "$VECTOR_PID" 2>/dev/null; then
    kill "$VECTOR_PID" 2>/dev/null || true
    wait "$VECTOR_PID" 2>/dev/null || true
  fi
  VECTOR_PID=""
}
trap 'stop_vector; rm -f "$CFG"' EXIT

if [[ ! -x "$VECTOR_BIN" ]]; then
  mkdir -p "$CACHE"
  echo "downloading vector $VECTOR_VERSION" >&2
  fetch_url "$ARCHIVE" "$URL"
  rm -rf "$CACHE/vector-$VECTOR_VERSION"
  mkdir -p "$CACHE/vector-$VECTOR_VERSION"
  tar -xzf "$ARCHIVE" -C "$CACHE/vector-$VECTOR_VERSION" --strip-components=2
fi

psql -v ON_ERROR_STOP=1 -q <<SQL
DROP TABLE IF EXISTS $TABLE;
CREATE TABLE $TABLE (
    id BIGINT PRIMARY KEY,
    name TEXT,
    value DOUBLE PRECISION
);
SQL

ENDPOINT="postgresql://$PGUSER:$PGPASSWORD@$PGHOST:$PGPORT/$PGDATABASE?sslmode=require"
sed -e "s|__ENDPOINT__|$ENDPOINT|g" -e "s|__TABLE__|$TABLE|g" \
  "$DIR/vector.toml" >"$CFG"

wait_for_rows() {
  local expected=$1
  for _ in $(seq 1 60); do
    local actual
    actual=$(psql -Atc "SELECT count(*) FROM $TABLE")
    if [[ "$actual" == "$expected" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "vector: expected $expected rows, got $(psql -Atc "SELECT count(*) FROM $TABLE")" >&2
  return 1
}

run_batch() {
  local payload=$1
  printf '%s\n' "$payload" | "$VECTOR_BIN" --config "$CFG" --quiet &
  VECTOR_PID=$!
}

# A three-event batch crosses the sink's max_events=2 boundary.
run_batch '{"id":1,"name":"one","value":1.5}
{"id":2,"name":"two","value":2.5}
{"id":3,"name":"three","value":3.5}'
wait_for_rows 3
stop_vector

ensure_rows=$(psql -Atc "SELECT id, name, value FROM $TABLE ORDER BY id")
[[ "$ensure_rows" == $'1|one|1.5\n2|two|2.5\n3|three|3.5' ]] || {
  echo "vector: unexpected rows: $ensure_rows" >&2
  exit 1
}

echo "PASS case=vector-postgres-sink version=$VECTOR_VERSION rows=3 batch=2"
