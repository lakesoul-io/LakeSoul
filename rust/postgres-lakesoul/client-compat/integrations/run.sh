#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run the data-integration baselines against a disposable `lakesoul
# pg_endpoint` process. Each tool directory owns its configuration and
# assertions; this runner only supplies a TLS server, a warehouse and the PG*
# environment.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$DIR/../../.." && pwd)
BIN=${POSTGRES_LAKESOUL_BIN:-"$ROOT/rust/target/test-fast/lakesoul"}
if [[ ! -x "$BIN" ]]; then
  BIN="$ROOT/rust/target/debug/lakesoul"
fi
if [[ ! -x "$BIN" ]]; then
  echo "lakesoul binary not found; build it with:" >&2
  echo "  cargo build --profile test-fast -p lakesoul --bin lakesoul" >&2
  exit 1
fi
# The merged binary selects its role with a subcommand; set
# POSTGRES_LAKESOUL_SUBCOMMAND= when pointing at the old standalone binary.
BIN_SUBCOMMAND=${POSTGRES_LAKESOUL_SUBCOMMAND-pg_endpoint}
BIN_ARGS=()
if [[ -n "$BIN_SUBCOMMAND" ]]; then
  BIN_ARGS=("$BIN_SUBCOMMAND")
fi

if ! command -v psql >/dev/null 2>&1; then
  echo "psql is required for the integration assertions" >&2
  exit 1
fi

TOOLS=${TOOLS:-"vector,dlt"}
HOST=127.0.0.1
PORT=${CLIENT_COMPAT_PORT:-$(python3 - <<'PY'
import socket
sock = socket.socket()
sock.bind(("127.0.0.1", 0))
print(sock.getsockname()[1])
sock.close()
PY
)}
DATABASE=default
USER=${PGUSER:-lakesoul_test}
PASSWORD=${PGPASSWORD:-lakesoul_test}
WAREHOUSE=$(mktemp -d "${TMPDIR:-/tmp}/lakesoul-integrations.XXXXXX")
LOG="$WAREHOUSE/postgres-lakesoul.log"
SERVER_PID=""

cleanup() {
  status=$?
  trap - EXIT
  if [[ $status -ne 0 && -f "$LOG" ]]; then
    echo "---- lakesoul pg_endpoint log (last 200 lines) ----" >&2
    tail -200 "$LOG" >&2 || true
    echo "-----------------------------------------------" >&2
  fi
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$WAREHOUSE"
  exit "$status"
}
trap cleanup EXIT INT TERM

export TZ=UTC
export LAKESOUL_PG_URL=${LAKESOUL_PG_URL:-"jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified"}
export LAKESOUL_PG_USERNAME=${LAKESOUL_PG_USERNAME:-"lakesoul_test"}
export LAKESOUL_PG_PASSWORD=${LAKESOUL_PG_PASSWORD:-"lakesoul_test"}

TLS_DIR="$WAREHOUSE/tls"
mkdir -p "$TLS_DIR"
TLS_CERT="$TLS_DIR/server.crt"
TLS_KEY="$TLS_DIR/server.key"
if ! command -v openssl >/dev/null 2>&1; then
  echo "openssl is required to generate the TLS test certificate" >&2
  exit 1
fi
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 \
  -out "$TLS_KEY" >/dev/null 2>&1
openssl req -new -x509 -key "$TLS_KEY" -out "$TLS_CERT" -days 2 \
  -subj "/CN=localhost" >/dev/null 2>&1

export PGSSLMODE=require

"$BIN" "${BIN_ARGS[@]}" \
  --bind "$HOST" \
  --port "$PORT" \
  --warehouse-prefix "file://$WAREHOUSE" \
  --discovery none \
  --no-metrics \
  --worker-threads 2 \
  --max-connections 32 \
  --max-queries-per-user 32 \
  --max-result-rows 0 \
  --max-result-bytes 0 \
  --memory-limit 0 \
  --vortex-decode-budget 0 \
  --tls-cert "$TLS_CERT" \
  --tls-key "$TLS_KEY" \
  --require-tls \
  >"$LOG" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 120); do
  if pg_isready -h "$HOST" -p "$PORT" -d "$DATABASE" -U "$USER" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "lakesoul pg_endpoint exited before becoming ready" >&2
    exit 1
  fi
  sleep 1
done
pg_isready -h "$HOST" -p "$PORT" -d "$DATABASE" -U "$USER" >/dev/null

export PGHOST=$HOST
export PGPORT=$PORT
export PGDATABASE=$DATABASE
export PGUSER=$USER
export PGPASSWORD=$PASSWORD
export CLIENT_COMPAT_WAREHOUSE=$WAREHOUSE
export CLIENT_COMPAT_CACHE=${CLIENT_COMPAT_CACHE:-"$HOME/.cache/lakesoul-client-compat"}

IFS=',' read -ra SELECTED <<<"$TOOLS"
for tool in "${SELECTED[@]}"; do
  tool=${tool//[[:space:]]/}
  [[ -n "$tool" ]] || continue
  if [[ ! -x "$DIR/$tool/test.sh" ]]; then
    echo "unknown integration tool: $tool" >&2
    exit 1
  fi
  echo "== $tool =="
  "$DIR/$tool/test.sh"
done

echo "data integration baselines passed"
