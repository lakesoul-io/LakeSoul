#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

# Recheck the live ref, not the tag cached by checkout. The original push SHA
# stays fixed across reusable workflows and reruns of the same Actions run.
set -euo pipefail

if [[ ! $RELEASE_TAG =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ || $GITHUB_REF != "refs/tags/$RELEASE_TAG" ]]; then
  echo 'Expected the triggering Core release tag' >&2
  exit 1
fi
head=$(git rev-parse HEAD)
if [[ $head != "$GITHUB_SHA" ]]; then
  echo "Wrong release checkout: expected $GITHUB_SHA, got $head" >&2
  exit 1
fi
if ! remote=$(git ls-remote --exit-code --refs origin "$GITHUB_REF"); then
  echo "Cannot verify $GITHUB_REF on origin; refusing to publish" >&2
  exit 1
fi
if [[ $remote != "$GITHUB_SHA"$'\t'"$GITHUB_REF" ]]; then
  echo "$GITHUB_REF moved from $GITHUB_SHA; refusing to publish" >&2
  exit 1
fi
