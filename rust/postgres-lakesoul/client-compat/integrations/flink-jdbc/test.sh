#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Run the real Flink JDBC connector in a local MiniCluster. The changelog
# source exercises generated INSERT ... ON CONFLICT ... DO UPDATE and DELETE;
# the second table exercises the plain INSERT path.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
WORK=$(mktemp -d "${CLIENT_COMPAT_WAREHOUSE:-${TMPDIR:-/tmp}}/flink-jdbc.XXXXXX")
JAVA=${JAVA:-"${JAVA_HOME:+$JAVA_HOME/bin/}java"}

cleanup() {
  psql -q -c "DROP TABLE IF EXISTS flink_upsert, flink_append" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

# Run in a plain JVM rather than exec:java: Flink's MiniCluster creates its
# own user-code classloader, which does not reliably see flink-core through
# Maven's plugin classloader.
mvn -q -f "$DIR/pom.xml" compile dependency:build-classpath \
  -Dmdep.outputFile="$WORK/classpath.txt"
"$JAVA" -cp "$DIR/target/classes:$(cat "$WORK/classpath.txt")" \
  io.lakesoul.compat.FlinkJdbcSmoke \
  "$PGHOST" "$PGPORT" "$PGDATABASE" "$PGUSER" "$PGPASSWORD"
