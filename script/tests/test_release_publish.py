# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
import urllib.error
from email.message import Message
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from script import release_assets as assets
from script import release_publish as publish


class ReleaseRefTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        # Two private refs in a scratch repo: a pinned checkout and a movable
        # remote. No tags, hooks or commits in the developer's checkout.
        self.git("init", "--bare", "--quiet")
        self.git("remote", "add", "origin", str(self.root))
        self.commit = self.git("hash-object", "-w", "--stdin", content="original")
        self.git("update-ref", "refs/tags/checkout", self.commit)
        self.git("symbolic-ref", "HEAD", "refs/tags/checkout")
        self.tag = "refs/tags/v1.2.3"
        self.git("update-ref", self.tag, self.commit)

    def git(self, *args: str, content: str = "") -> str:
        return subprocess.check_output(
            ["git", *args], cwd=self.root, text=True, input=content
        ).strip()

    def guard(self, **overrides: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(assets.ROOT / "script/check_release_ref.sh")],
            env={
                **os.environ,
                "GITHUB_SHA": self.commit,
                "GITHUB_REF": self.tag,
                "RELEASE_TAG": "v1.2.3",
                **overrides,
            },
            cwd=self.root,
            capture_output=True,
            text=True,
        )

    def test_tag_moved_between_jobs_or_deleted(self) -> None:
        first = self.guard()
        self.assertEqual(0, first.returncode, first.stderr)
        moved = self.git("hash-object", "-w", "--stdin", content="later")
        self.git("update-ref", self.tag, moved)
        second = self.guard()
        self.assertNotEqual(0, second.returncode)
        self.assertIn("moved", second.stderr)
        self.git("update-ref", "-d", self.tag)
        self.assertNotEqual(0, self.guard().returncode)

    def test_wrong_checkout_or_trigger(self) -> None:
        self.assertNotEqual(0, self.guard(GITHUB_SHA="0" * 40).returncode)
        self.assertNotEqual(0, self.guard(GITHUB_REF="refs/heads/main").returncode)
        self.assertNotEqual(0, self.guard(RELEASE_TAG="v1.2.4").returncode)


class MavenPublicationTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.receipt = self.root / "core.json"
        self.commit = "a" * 40
        self.files = [
            Path("module/1.0.0/module-1.0.0" + ext)
            for ext in (".pom", ".jar", ".jar.asc")
        ]
        for path in self.files:
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_bytes(path.name.encode())

    @staticmethod
    def http_error(code: int) -> urllib.error.HTTPError:
        return urllib.error.HTTPError(
            "https://example.invalid", code, "error", Message(), None
        )

    def test_only_explicit_absence_allows_fresh_publication(self) -> None:
        files = [*self.files, Path("other.pom")]
        with patch("urllib.request.urlopen") as request:
            request.side_effect = [self.http_error(404), self.http_error(404)]
            self.assertTrue(publish.should_deploy(self.receipt, files, self.commit))
            request.side_effect = [self.http_error(404), BytesIO(b"occupied")]
            with self.assertRaisesRegex(assets.AssetError, "already exists"):
                publish.should_deploy(self.receipt, files, self.commit)
            for error in (self.http_error(403), self.http_error(503), TimeoutError()):
                request.side_effect = error
                with self.assertRaises(OSError):
                    publish.should_deploy(self.receipt, files, self.commit)

    def test_retry_after_core_only_deploys_presto(self) -> None:
        publish.record(self.receipt, self.files, self.root, self.commit)
        with patch("urllib.request.urlopen") as request:
            request.side_effect = [
                BytesIO((self.root / p).read_bytes()) for p in self.files
            ]
            self.assertFalse(
                publish.should_deploy(self.receipt, self.files, self.commit)
            )
            self.assertEqual(len(self.files), request.call_count)
            request.side_effect = self.http_error(404)
            self.assertTrue(
                publish.should_deploy(
                    self.root / "presto.json", [Path("presto.pom")], self.commit
                )
            )

    def test_receipt_requires_same_commit_and_exact_files(self) -> None:
        publish.record(self.receipt, self.files, self.root, self.commit)
        with patch("urllib.request.urlopen") as request:
            with self.assertRaises(assets.AssetError):
                publish.should_deploy(self.receipt, self.files, "b" * 40)
            with self.assertRaises(assets.AssetError):
                publish.should_deploy(self.receipt, self.files[:-1], self.commit)
            request.assert_not_called()
            request.return_value = BytesIO(b"different")
            with self.assertRaisesRegex(assets.AssetError, "checksum mismatch"):
                publish.should_deploy(self.receipt, self.files, self.commit)
            request.side_effect = self.http_error(404)
            with self.assertRaises(urllib.error.HTTPError):
                publish.should_deploy(self.receipt, self.files, self.commit)

    def test_downloaded_payloads_must_match_installed_bytes(self) -> None:
        publish.record(self.receipt, self.files, self.root, self.commit)
        for path in self.files:
            (self.root / path.name).write_bytes((self.root / path).read_bytes())
        publish.verify(self.receipt, self.files, self.commit, self.root)
        (self.root / self.files[-1].name).write_bytes(b"changed signature")
        with self.assertRaisesRegex(assets.AssetError, "checksum mismatch"):
            publish.verify(self.receipt, self.files, self.commit, self.root)
