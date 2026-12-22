#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run the real SeaTunnel local engine with its JDBC sink. The upsert job
# exercises the Postgres dialect's generated
# `INSERT ... ON CONFLICT ... DO UPDATE` statement; the append job uses the
# generated plain INSERT.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$DIR/../versions.env"
source "$DIR/../download.sh"

CACHE=${CLIENT_COMPAT_CACHE:-"$HOME/.cache/lakesoul-client-compat"}
SEATUNNEL_HOME=${SEATUNNEL_HOME:-"$CACHE/apache-seatunnel-$SEATUNNEL_VERSION"}
ARCHIVE="$CACHE/apache-seatunnel-$SEATUNNEL_VERSION-bin.tar.gz"
SEATUNNEL_ARCHIVE="apache-seatunnel-$SEATUNNEL_VERSION-bin.tar.gz"
# dlcdn.apache.org is the fast primary, but shared CI egress IPs often get 429
# from it. archive.apache.org is a separate, slower mirror; try it before the
# other Apache CDN hostname.
SEATUNNEL_URLS=(
  "https://dlcdn.apache.org/seatunnel/$SEATUNNEL_VERSION/$SEATUNNEL_ARCHIVE"
  "https://archive.apache.org/dist/seatunnel/$SEATUNNEL_VERSION/$SEATUNNEL_ARCHIVE"
  "https://downloads.apache.org/seatunnel/$SEATUNNEL_VERSION/$SEATUNNEL_ARCHIVE"
)
UPSERT_TABLE=seatunnel_upsert
APPEND_TABLE=seatunnel_append
WORK=$(mktemp -d "${CLIENT_COMPAT_WAREHOUSE:-${TMPDIR:-/tmp}}/seatunnel.XXXXXX")

cleanup() {
  psql -q -c "DROP TABLE IF EXISTS $UPSERT_TABLE, $APPEND_TABLE" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

# Maven Central answers 429 when CI's shared egress IPs exceed its rate limit,
# on both of its hostnames. Try the Google mirror from .mvn/settings.xml first.
fetch_maven() {
  local dest=$1
  local path=$2
  if [[ ! -f "$dest" ]]; then
    fetch_url "$dest" \
      "https://maven-central-asia.storage-download.googleapis.com/maven2/$path" \
      "https://repo1.maven.org/maven2/$path"
  fi
}

install_connector() {
  local artifact=$1
  local dest=$2
  fetch_maven "$dest" \
    "org/apache/seatunnel/$artifact/$SEATUNNEL_VERSION/$artifact-$SEATUNNEL_VERSION.jar"
}

if [[ ! -x "$SEATUNNEL_HOME/bin/seatunnel.sh" ]]; then
  mkdir -p "$CACHE"
  echo "downloading SeaTunnel $SEATUNNEL_VERSION" >&2
  fetch_url "$ARCHIVE" "${SEATUNNEL_URLS[@]}"
  rm -rf "$SEATUNNEL_HOME"
  mkdir -p "$SEATUNNEL_HOME"
  tar -xzf "$ARCHIVE" -C "$SEATUNNEL_HOME" --strip-components=1
fi

mkdir -p "$SEATUNNEL_HOME/connectors" "$SEATUNNEL_HOME/lib"
install_connector connector-jdbc "$SEATUNNEL_HOME/connectors/connector-jdbc-$SEATUNNEL_VERSION.jar"
install_connector connector-fake "$SEATUNNEL_HOME/connectors/connector-fake-$SEATUNNEL_VERSION.jar"
fetch_maven "$SEATUNNEL_HOME/lib/postgresql-42.7.8.jar" \
  "org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar"

PG_URL="jdbc:postgresql://$PGHOST:$PGPORT/$PGDATABASE?sslmode=require"
render() {
  local template=$1
  local table=$2
  sed -e "s|__URL__|$PG_URL|g" \
      -e "s|__USER__|$PGUSER|g" \
      -e "s|__PASSWORD__|$PGPASSWORD|g" \
      -e "s|__TABLE__|$table|g" \
      "$template" >"$WORK/$(basename "$template" .conf)-$table.conf"
  echo "$WORK/$(basename "$template" .conf)-$table.conf"
}

psql -v ON_ERROR_STOP=1 -q <<SQL
DROP TABLE IF EXISTS $UPSERT_TABLE;
CREATE TABLE $UPSERT_TABLE (id BIGINT PRIMARY KEY, val TEXT);
DROP TABLE IF EXISTS $APPEND_TABLE;
CREATE TABLE $APPEND_TABLE (id BIGINT, val TEXT);
SQL

run_job() {
  local config=$1
  (cd "$SEATUNNEL_HOME" && ./bin/seatunnel.sh -m local -c "$config")
}

run_job "$(render "$DIR/upsert.conf" "public.$UPSERT_TABLE")"
rows=$(psql -Atc "SELECT id, val FROM $UPSERT_TABLE ORDER BY id")
[[ "$rows" == $'1|one\n2|two\n3|three' ]] || {
  echo "SeaTunnel upsert initial rows: $rows" >&2
  exit 1
}

run_job "$(render "$DIR/update.conf" "public.$UPSERT_TABLE")"
rows=$(psql -Atc "SELECT id, val FROM $UPSERT_TABLE ORDER BY id")
[[ "$rows" == $'1|ONE\n2|two\n3|three\n4|four' ]] || {
  echo "SeaTunnel upsert updated rows: $rows" >&2
  exit 1
}

run_job "$(render "$DIR/append.conf" "public.$APPEND_TABLE")"
rows=$(psql -Atc "SELECT id, val FROM $APPEND_TABLE ORDER BY id")
[[ "$rows" == $'1|one\n2|two\n3|three' ]] || {
  echo "SeaTunnel append rows: $rows" >&2
  exit 1
}

echo "PASS case=seatunnel-jdbc version=$SEATUNNEL_VERSION upsert=on_conflict append=insert"
