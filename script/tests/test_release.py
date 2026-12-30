# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import importlib.util
import io
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "lakesoul_release", REPOSITORY / "script/release.py"
)
assert SPEC is not None and SPEC.loader is not None
release = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = release
SPEC.loader.exec_module(release)

FIXTURE_FILES = [
    "pom.xml",
    "Cargo.toml",
    "integrations/lakesoul-common/pom.xml",
    "integrations/native-io/lakesoul-io-java/pom.xml",
    "integrations/lakesoul-spark/pom.xml",
    "integrations/lakesoul-flink/pom.xml",
    "integrations/lakesoul-presto/pom.xml",
    "python/pyproject.toml",
    "python/Cargo.toml",
    "python/uv.lock",
    "website/docusaurus.config.js",
]
FIXTURE_FILES.extend(
    path.relative_to(REPOSITORY).as_posix()
    for path in REPOSITORY.glob("rust/*/Cargo.toml")
)


class ReleaseToolTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        for relative in FIXTURE_FILES:
            destination = self.root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(REPOSITORY / relative, destination)

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def run_main(self, *arguments: str) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            result = release.main(list(arguments), root=self.root)
        return result, stdout.getvalue(), stderr.getvalue()

    def next_core_version(self) -> str:
        current = release.core_version(self.root).version
        return f"{current.major}.{current.minor + 1}.0"

    def test_repository_versions_are_synchronized(self) -> None:
        self.assertEqual([], release.validate(self.root))

    def test_check_reports_core_cargo_mismatch(self) -> None:
        current = release.core_version(self.root).cargo
        wrong = "9.9.9-dev.0"
        cargo = self.root / "Cargo.toml"
        cargo.write_text(
            cargo.read_text(encoding="utf-8").replace(
                f'version = "{current}"', f'version = "{wrong}"', 1
            ),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn(f"workspace version '{wrong}' != '{current}'", stderr)

    def test_check_reports_core_crate_version_override(self) -> None:
        current = release.core_version(self.root).cargo
        wrong = "9.9.9-dev.0"
        cargo = self.root / "rust/lakesoul-io/Cargo.toml"
        cargo.write_text(
            cargo.read_text(encoding="utf-8").replace(
                "version.workspace = true", f'version = "{wrong}"', 1
            ),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn(f"package version '{wrong}' != '{current}'", stderr)

    def test_check_requires_publish_false_for_every_crate(self) -> None:
        cargo = self.root / "rust/lakesoul-common/Cargo.toml"
        cargo.write_text(
            cargo.read_text(encoding="utf-8").replace("publish = false\n", "", 1),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn("package must set publish = false", stderr)

    def test_check_requires_experimental_crate_marker(self) -> None:
        cargo = self.root / "rust/lakesoul-flight/Cargo.toml"
        cargo.write_text(
            cargo.read_text(encoding="utf-8").replace("Experimental ", "", 1),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn("Experimental crate must be marked outside Core GA", stderr)

    def test_check_rejects_cargo_publish_in_workflow(self) -> None:
        workflow = self.root / ".github/workflows/release.yml"
        workflow.parent.mkdir(parents=True)
        workflow.write_text("steps:\n  - run: cargo publish\n", encoding="utf-8")

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn("release workflows must not run cargo publish", stderr)

    def test_check_reports_runtime_artifact_id_mismatch(self) -> None:
        pom = self.root / "integrations/lakesoul-spark/pom.xml"
        pom.write_text(
            pom.read_text(encoding="utf-8").replace(
                "lakesoul-spark-3.5_2.12", "lakesoul-spark", 1
            ),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn(
            "artifactId 'lakesoul-spark' != 'lakesoul-spark-3.5_2.12'", stderr
        )

    def test_set_core_synchronizes_development_versions_only(self) -> None:
        stable = release.website_version(self.root)
        target = self.next_core_version()
        result, stdout, stderr = self.run_main("set-core", f"{target}-SNAPSHOT")

        self.assertEqual(0, result, stderr)
        self.assertIn("Updating pom.xml", stdout)
        self.assertIn("Updating Cargo.toml", stdout)
        self.assertEqual(f"{target}-SNAPSHOT", release.core_version(self.root).maven)
        self.assertIn(
            f'version = "{target}-dev.0"',
            (self.root / "Cargo.toml").read_text(encoding="utf-8"),
        )
        self.assertEqual(stable, release.website_version(self.root))

    def test_set_core_final_leaves_website_on_published_version(self) -> None:
        stable = release.website_version(self.root)
        target = self.next_core_version()
        result, _, stderr = self.run_main("set-core", target)

        self.assertEqual(0, result, stderr)
        self.assertEqual(target, release.core_version(self.root).maven)
        self.assertIn(
            f'version = "{target}"',
            (self.root / "Cargo.toml").read_text(encoding="utf-8"),
        )
        self.assertEqual(stable, release.website_version(self.root))
        self.assertEqual([], release.validate(self.root))

    def test_set_website_stable_requires_matching_final_core(self) -> None:
        wrong = self.next_core_version()
        result, _, stderr = self.run_main("set-website-stable", wrong)
        self.assertEqual(1, result)
        self.assertIn("requires matching final Core", stderr)

        core = release.core_version(self.root)
        self.assertEqual(0, self.run_main("set-core", str(core.version))[0])
        result, _, stderr = self.run_main("set-website-stable", str(core.version))
        self.assertEqual(0, result, stderr)
        self.assertEqual(str(core.version), str(release.website_version(self.root)))

    def test_set_python_maps_pep440_development_version_to_cargo(self) -> None:
        current = release.python_version(self.root).version
        target = f"{current.major}.{current.minor + 1}.0"
        result, _, stderr = self.run_main("set-python", f"{target}.dev0")

        self.assertEqual(0, result, stderr)
        self.assertEqual(f"{target}.dev0", release.python_version(self.root).python)
        self.assertIn(
            f'version = "{target}-dev.0"',
            (self.root / "python/Cargo.toml").read_text(encoding="utf-8"),
        )
        self.assertIn(
            f'name = "lakesoul"\nversion = "{target}.dev0"',
            (self.root / "python/uv.lock").read_text(encoding="utf-8"),
        )
        self.assertEqual([], release.validate(self.root))

    def test_check_reports_python_lock_mismatch(self) -> None:
        current = release.python_version(self.root).python
        wrong = "9.9.9.dev0"
        lock = self.root / "python/uv.lock"
        lock.write_text(
            lock.read_text(encoding="utf-8").replace(
                f'name = "lakesoul"\nversion = "{current}"',
                f'name = "lakesoul"\nversion = "{wrong}"',
                1,
            ),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn(f"python/uv.lock: version '{wrong}' != '{current}'", stderr)

    def test_set_check_mode_reports_without_modifying(self) -> None:
        before = (self.root / "pom.xml").read_text(encoding="utf-8")

        result, stdout, stderr = self.run_main(
            "set-core", f"{self.next_core_version()}-SNAPSHOT", "--check"
        )

        self.assertEqual(1, result)
        self.assertIn("Would update pom.xml", stdout)
        self.assertIn("version files are not synchronized", stderr)
        self.assertEqual(before, (self.root / "pom.xml").read_text(encoding="utf-8"))

    def test_core_and_python_tags_require_matching_final_versions(self) -> None:
        core = self.next_core_version()
        python = str(release.python_version(self.root).version)
        self.assertEqual(0, self.run_main("set-core", core)[0])
        self.assertEqual(0, self.run_main("set-website-stable", core)[0])
        self.assertEqual(0, self.run_main("check-tag", f"v{core}")[0])
        self.assertEqual(0, self.run_main("set-python", python)[0])
        self.assertEqual(0, self.run_main("check-tag", f"py-v{python}")[0])

    def test_core_tag_rejects_snapshot(self) -> None:
        core = self.next_core_version()
        self.assertEqual(0, self.run_main("set-core", f"{core}-SNAPSHOT")[0])
        result, _, stderr = self.run_main("check-tag", f"v{core}")
        self.assertEqual(1, result)
        self.assertIn("requires a final Core version", stderr)

    def test_core_tag_rejects_mismatched_final_version(self) -> None:
        core = self.next_core_version()
        self.assertEqual(0, self.run_main("set-core", core)[0])
        self.assertEqual(0, self.run_main("set-website-stable", core)[0])
        result, _, stderr = self.run_main("check-tag", f"v{self.next_core_version()}")
        self.assertEqual(1, result)
        self.assertIn("does not match Core version", stderr)

    def test_tag_rejects_unsupported_format(self) -> None:
        result, _, stderr = self.run_main("check-tag", "release-4.0.0")
        self.assertEqual(1, result)
        self.assertIn("unsupported tag", stderr)

    def test_set_operations_reject_unsupported_versions(self) -> None:
        for operation, version in (
            ("set-core", "4.0"),
            ("set-core", "04.0.0-SNAPSHOT"),
            ("set-python", "2.0.0-dev.0"),
        ):
            with self.subTest(operation=operation, version=version):
                result, _, stderr = self.run_main(operation, version)
                self.assertEqual(1, result)
                self.assertIn("unsupported", stderr)

    def test_check_reports_website_version_ahead_of_core(self) -> None:
        stable = release.website_version(self.root)
        ahead = self.next_core_version()
        config = self.root / "website/docusaurus.config.js"
        config.write_text(
            config.read_text(encoding="utf-8").replace(
                f"VERSION: '{stable}'", f"VERSION: '{ahead}'", 1
            ),
            encoding="utf-8",
        )

        result, _, stderr = self.run_main("check")

        self.assertEqual(1, result)
        self.assertIn(
            f"website stable version {ahead} is ahead of unpublished Core "
            f"{release.core_version(self.root).maven}",
            stderr,
        )

    def test_core_tag_requires_matching_website_version(self) -> None:
        core = self.next_core_version()
        tag = f"v{core}"
        other = release.website_version(self.root)
        self.assertEqual(0, self.run_main("set-core", core)[0])

        result, _, stderr = self.run_main("check-tag", tag)

        self.assertEqual(1, result)
        self.assertIn(
            f"Core tag '{tag}' requires the website stable version to match, "
            f"got {other}",
            stderr,
        )


if __name__ == "__main__":
    unittest.main()
