#!/bin/bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# PostgreSQL wire endpoint only: no metadata PostgreSQL, no worker. The
# container connects to an external metadata database and writes to the
# warehouse prefix passed on the command line.
set -Eeuo pipefail

mkdir -p /warehouse /var/scratch /var/log/lakesoul

if [[ "$(id -u)" == "0" ]]; then
    chown -R 65534:65534 /warehouse /var/scratch /var/log/lakesoul
    exec setpriv --reuid=65534 --regid=65534 --clear-groups \
        /app/postgres-lakesoul "$@"
fi

exec /app/postgres-lakesoul "$@"
