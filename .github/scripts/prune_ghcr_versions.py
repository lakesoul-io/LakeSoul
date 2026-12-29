#!/usr/bin/env python3
"""Prune old development image versions from a GHCR container package.

The image workflows tag daily development builds with ``dev-<short-sha>`` and
``dev-latest``. Release builds use tags such as ``<version>`` and ``latest``.
Only package versions whose tags are all ``dev-*`` are eligible for deletion,
so release versions are never removed. The newest ``--keep`` eligible versions,
ordered by creation time, are retained.
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

API_VERSION = "2022-11-28"


def request_json(method, url, token):
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "User-Agent": "lakesoul-ghcr-prune",
        "X-GitHub-Api-Version": API_VERSION,
    }
    request = urllib.request.Request(url, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request) as response:
            body = response.read()
            return response.status, body
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def error_message(body):
    try:
        payload = json.loads(body.decode("utf-8"))
        return payload.get("message") or body.decode("utf-8", errors="replace")
    except (UnicodeDecodeError, json.JSONDecodeError):
        return body.decode("utf-8", errors="replace")


def list_versions(api_url, owner, package, token):
    quoted_owner = urllib.parse.quote(owner, safe="")
    quoted_package = urllib.parse.quote(package, safe="")
    last_error = None

    # Packages can be owned by an organization or a user depending on the
    # repository that runs the workflow.
    for owner_kind in ("orgs", "users"):
        versions = []
        page = 1
        while True:
            url = (
                f"{api_url}/{owner_kind}/{quoted_owner}/packages/container/"
                f"{quoted_package}/versions?per_page=100&page={page}"
            )
            status, body = request_json("GET", url, token)
            if status != 200:
                if page == 1 and status == 404:
                    last_error = (status, body)
                    break
                raise RuntimeError(
                    f"listing package versions failed ({status}): "
                    f"{error_message(body)}"
                )
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, list):
                raise RuntimeError(
                    "unexpected package versions response: expected a JSON list"
                )
            versions.extend(payload)
            if len(payload) < 100:
                return owner_kind, versions
            page += 1
        if last_error is None:
            continue
        # Try the user package endpoint only when the organization endpoint
        # returned not found.
        if last_error[0] != 404:
            raise RuntimeError(
                f"listing package versions failed ({last_error[0]}): "
                f"{error_message(last_error[1])}"
            )

    if last_error is not None:
        raise RuntimeError(
            f"listing package versions failed ({last_error[0]}): "
            f"{error_message(last_error[1])}"
        )
    return None, []


def version_tags(version):
    metadata = version.get("metadata") or {}
    container = metadata.get("container") or {}
    tags = container.get("tags") or []
    return [str(tag) for tag in tags]


def is_dev_only(version):
    tags = version_tags(version)
    return bool(tags) and all(tag.startswith("dev-") for tag in tags)


def created_timestamp(version):
    raw = version.get("created_at") or ""
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


def sort_key(version):
    return (created_timestamp(version), int(version.get("id") or 0))


def delete_version(api_url, owner_kind, owner, package, version_id, token):
    quoted_owner = urllib.parse.quote(owner, safe="")
    quoted_package = urllib.parse.quote(package, safe="")
    url = (
        f"{api_url}/{owner_kind}/{quoted_owner}/packages/container/"
        f"{quoted_package}/versions/{version_id}"
    )
    status, body = request_json("DELETE", url, token)
    if status == 204:
        return True
    if status == 404:
        return False
    raise RuntimeError(
        f"deleting package version {version_id} failed ({status}): "
        f"{error_message(body)}"
    )


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Keep only the newest development versions of a GHCR image."
    )
    parser.add_argument("--owner", required=True, help="Package owner (org or user)")
    parser.add_argument("--package", required=True, help="Container package name")
    parser.add_argument(
        "--keep",
        type=int,
        default=7,
        help="Number of newest dev-only versions to keep (default: 7)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the versions that would be deleted without deleting them",
    )
    parser.add_argument(
        "--api-url",
        default=os.environ.get("GITHUB_API_URL", "https://api.github.com"),
        help="GitHub API base URL",
    )
    args = parser.parse_args(argv)

    if args.keep < 0:
        parser.error("--keep must be nonnegative")

    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        print("ERROR: GITHUB_TOKEN is required", file=sys.stderr)
        return 1

    try:
        owner_kind, versions = list_versions(
            args.api_url.rstrip("/"), args.owner, args.package, token
        )
        if owner_kind is None:
            raise RuntimeError(
                f"container package {args.owner}/{args.package} was not found"
            )

        dev_versions = sorted(
            (version for version in versions if is_dev_only(version)),
            key=sort_key,
        )
        # Keep the newest `args.keep` dev-only versions. Any version carrying a
        # release or `latest` tag is not in `dev_versions` and is never touched.
        if args.keep == 0:
            to_delete = dev_versions
            to_keep = []
        else:
            to_delete = dev_versions[:-args.keep]
            to_keep = dev_versions[-args.keep :]

        print(
            f"{args.owner}/{args.package}: {len(versions)} versions total, "
            f"{len(dev_versions)} dev-only; keeping {len(to_keep)}, "
            f"deleting {len(to_delete)}"
        )
        for version in to_keep:
            print(
                f"keep version {version.get('id')}: "
                f"{', '.join(version_tags(version))}"
            )

        for version in to_delete:
            version_id = version.get("id")
            tags = ", ".join(version_tags(version))
            if args.dry_run:
                print(f"would delete version {version_id}: {tags}")
                continue
            if delete_version(
                args.api_url.rstrip("/"),
                owner_kind,
                args.owner,
                args.package,
                version_id,
                token,
            ):
                print(f"deleted version {version_id}: {tags}")
            else:
                print(f"version {version_id} was already deleted: {tags}")
    except (RuntimeError, urllib.error.URLError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
