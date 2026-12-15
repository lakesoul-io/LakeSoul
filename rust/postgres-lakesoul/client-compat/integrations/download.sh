#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Download helper shared by the data-integration baselines.
#
# CI runners share egress IPs with other builds, so Apache CDN and GitHub
# release downloads occasionally answer 429/5xx. Retry transient failures with
# backoff, try every supplied mirror in order, and only move a fully downloaded
# file into place so an interrupted transfer can never be mistaken for a cache
# hit.

fetch_url() {
  local destination=$1
  shift
  local partial="${destination}.part.$$"
  local url attempt

  for attempt in 1 2 3; do
    for url in "$@"; do
      rm -f "$partial"
      if curl -fsSL --connect-timeout 30 --max-time 1800 \
        --retry 2 --retry-delay 5 --retry-max-time 600 \
        "$url" -o "$partial"; then
        mv -f "$partial" "$destination"
        return 0
      fi
      echo "download failed (url=$url attempt=$attempt); trying next mirror" >&2
      rm -f "$partial"
    done
    sleep $((attempt * 10))
  done

  echo "could not download $destination from: $*" >&2
  return 1
}
