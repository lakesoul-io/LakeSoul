#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Guard immutable Maven uploads and verify same-run publication receipts."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

try:
    from . import release_assets as assets
except ImportError:
    import release_assets as assets

PRESTO = "integrations/lakesoul-presto/pom.xml"
GROUPS = {
    "core": tuple(pom for pom in assets.CENTRAL_POMS if pom != PRESTO),
    "presto": (PRESTO,),
}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def record(receipt: Path, files: list[Path], repository: Path, commit: str) -> None:
    # Read the actual installed payloads of this deploy, not a subsequent rebuild.
    checksums = {path.name: digest(repository / path) for path in files}
    receipt.parent.mkdir(parents=True, exist_ok=True)
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump({"commit": commit, "sha256": checksums}, stream, sort_keys=True)


def verify(
    receipt: Path, files: list[Path], commit: str, downloaded: Path | None
) -> None:
    data = json.loads(receipt.read_text(encoding="utf-8"))
    if data["commit"] != commit or set(data["sha256"]) != {p.name for p in files}:
        raise assets.AssetError(f"{receipt}: wrong release commit or artifact set")
    for path in files:
        if downloaded is None:
            with urllib.request.urlopen(
                f"{assets.DEFAULT_CENTRAL}/{path.as_posix()}", timeout=60
            ) as response:
                actual = hashlib.file_digest(response, "sha256").hexdigest()
        else:
            actual = digest(downloaded / path.name)
        if data["sha256"][path.name] != actual:
            raise assets.AssetError(f"Central checksum mismatch: {path.name}")


def should_deploy(receipt: Path, files: list[Path], commit: str) -> bool:
    if receipt.is_file():
        verify(receipt, files, commit, downloaded=None)
        print(f"Verified {receipt} against Maven Central; not redeploying.")
        return False

    # No proof of a previous successful deploy. Only an explicit 404 for every
    # coordinate permits a fresh upload. Don't treat network failures as absence.
    for path in files:
        if path.suffix != ".pom":
            continue
        url = f"{assets.DEFAULT_CENTRAL}/{path.as_posix()}"
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, method="HEAD"), timeout=30
            ):
                raise assets.AssetError(
                    f"{path.name} already exists without a same-run receipt; "
                    "stop and reconcile the original publication"
                )
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "record", "verify"))
    parser.add_argument("group", choices=GROUPS)
    args = parser.parse_args()
    try:
        files = assets.central_files(assets.ROOT, GROUPS[args.group])
        receipt = Path("central-receipts") / f"{args.group}.json"
        commit = os.environ["GITHUB_SHA"]
        if args.operation == "prepare":
            deploy = should_deploy(receipt, files, commit)
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
                print(f"deploy={str(deploy).lower()}", file=output)
        elif args.operation == "record":
            record(receipt, files, Path.home() / ".m2/repository", commit)
        else:
            verify(receipt, files, commit, Path("central-artifacts"))
    except (
        OSError,
        ValueError,
        KeyError,
        assets.AssetError,
        assets.release.ReleaseError,
    ) as error:
        print(f"Publication blocked: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
