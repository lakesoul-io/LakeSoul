#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# Runs the adapter against a LakeSoul PostgreSQL endpoint or a regular
# PostgreSQL instance.  The script recreates its own tables (all prefixed
# dbt_it_) and can be rerun safely.
#
#   LAKESOUL_DBT_HOST=127.0.0.1 \
#   LAKESOUL_DBT_PORT=55432 \
#   LAKESOUL_DBT_USER=lakesoul_test \
#   LAKESOUL_DBT_PASSWORD=lakesoul_test \
#   LAKESOUL_DBT_DATABASE=default \
#   ./run.sh

HOST="${LAKESOUL_DBT_HOST:-127.0.0.1}"
PORT="${LAKESOUL_DBT_PORT:-5432}"
USER="${LAKESOUL_DBT_USER:-lakesoul_test}"
PASSWORD="${LAKESOUL_DBT_PASSWORD:-lakesoul_test}"
DATABASE="${LAKESOUL_DBT_DATABASE:-default}"
SCHEMA="${LAKESOUL_DBT_SCHEMA:-public}"
THREADS="${LAKESOUL_DBT_THREADS:-2}"
# Snapshot targets are created with the LakeSoul CTAS `primary_key` option,
# which plain PostgreSQL rejects. Set to 0 when running the adapter's SQL
# against PostgreSQL.
SNAPSHOTS="${LAKESOUL_DBT_SNAPSHOTS:-1}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE_DIR="$(mktemp -d)"
trap 'rm -rf "${PROFILE_DIR}"' EXIT

cat > "${PROFILE_DIR}/profiles.yml" <<YAML
dbt_lakesoul_integration:
  target: dev
  outputs:
    dev:
      type: lakesoul
      host: ${HOST}
      port: ${PORT}
      user: ${USER}
      password: ${PASSWORD}
      dbname: ${DATABASE}
      schema: ${SCHEMA}
      threads: ${THREADS}
YAML

export DBT_PROFILES_DIR="${PROFILE_DIR}"

cd "${SCRIPT_DIR}"
dbt seed --no-version-check
dbt run --no-version-check
# Snapshot twice with changed source data: the first run creates the target
# with a CTAS primary key, the second closes the old version and inserts the
# new one through UPDATE ... FROM the staging temp table.
SNAPSHOT_TEST_EXCLUDE=""
if [ "${SNAPSHOTS}" = "1" ]; then
  dbt snapshot --no-version-check
  dbt run --no-version-check --select dbt_it_snapshot_source --vars '{population_offset: 100}'
  dbt snapshot --no-version-check
else
  SNAPSHOT_TEST_EXCLUDE="--exclude dbt_it_snapshot_history"
fi
dbt test --no-version-check ${SNAPSHOT_TEST_EXCLUDE}
dbt test --no-version-check --select dbt_it_table_unit
dbt docs generate --no-version-check
# A second run exercises the incremental upsert autocommit path.
dbt run --no-version-check

echo "dbt-lakesoul integration checks passed."
