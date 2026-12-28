# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Ray regression: ``build_index_daft`` distributes text-index shards.

The removed distribution test replayed the ``into_partitions`` + ``@daft.cls``
pattern without calling the public build entry point. This test replaces the
shard UDF with a probe that records worker PIDs, but drives the real
``build_index_daft`` orchestration so a regression that stops repartitioning
or stops using the class-UDF actor pool fails here.

Daft's execution runner is process-global, so this module needs its own pytest
process (the dedicated Ray CI step). Running it after native-runner tests would
leave the already-initialized runner in place and make the probe run on one
executor.
"""

from __future__ import annotations

import json
import os
import uuid
from types import SimpleNamespace

import pytest


def _is_ray_test_enabled() -> bool:
    return os.environ.get("LAKESOUL_DAFT_RAY_TEST") == "1"


def _table() -> SimpleNamespace:
    return SimpleNamespace(
        name="text_build_ray",
        namespace="default",
        table_id="text-build-ray",
        primary_keys=["id"],
        properties={
            "text_index_columns": json.dumps(
                [{"column": "body", "tokenizer": "default"}]
            )
        },
        path="file:///tmp/lakesoul_test/text_build_ray",
        catalog=SimpleNamespace(object_store_options={}),
    )


def _file_infos(partitions: int = 2, buckets: int = 6) -> list[SimpleNamespace]:
    files = []
    for p in range(partitions):
        partition = f"dt=2026-08-{25 + p}"
        for bucket in range(buckets):
            files.append(
                SimpleNamespace(
                    partition=partition,
                    path=(
                        f"file:///tmp/lakesoul_test/text_build_ray/{partition}/"
                        f"part-{uuid.uuid4().hex}_{bucket:04d}.parquet"
                    ),
                    existing_columns=["id", "body"],
                )
            )
    return files


def test_build_index_daft_ray_distribution(tmp_path, monkeypatch) -> None:
    if not _is_ray_test_enabled():
        pytest.skip(
            "set LAKESOUL_DAFT_RAY_TEST=1 to enable the multi-executor Daft test"
        )

    import ray

    pid_log = tmp_path / "pids.log"
    try:
        ray.init(
            runtime_env={
                "excludes": [".venv", "target", "**/__pycache__", "*.so", "*.whl"],
            },
            ignore_reinit_error=True,
            num_cpus=4,
            log_to_driver=False,
        )
    except Exception as error:  # noqa: BLE001
        pytest.fail(f"could not start a local Ray cluster: {error}")

    try:
        from daft import set_execution_config, set_runner_ray

        set_execution_config(maintain_order=False)
        set_runner_ray(noop_if_initialized=True)

        from lakesoul.daft import index_build

        class Probe:
            def __init__(self, pid_log: str = str(pid_log)) -> None:
                self._pid_log = pid_log

            def __call__(
                self,
                file_paths,
                store_config_json,
                pk_columns,
                kind,
                config_json,
            ) -> str:
                with open(self._pid_log, "a") as f:
                    f.write(f"{os.getpid()}\n")
                return "ok"

        monkeypatch.setattr(index_build, "_BuildIndexShard", Probe)
        monkeypatch.setattr(index_build, "compact_index", lambda *args, **kwargs: 0)

        file_infos = _file_infos()
        assert len(file_infos) == 12

        index_build.build_index_daft(
            _table(),
            SimpleNamespace(files=file_infos),
        )

        executions = pid_log.read_text().split()
        assert len(executions) == len(file_infos), (
            f"expected {len(file_infos)} shard executions, got {len(executions)}"
        )

        workers = set(executions)
        assert len(workers) > 1, (
            f"expected shards to run on multiple Ray workers, but all ran on {workers}"
        )
        print(
            f"[distributed] {len(executions)} text-index shards ran on "
            f"{len(workers)} workers (pids={sorted(workers)})"
        )
    finally:
        ray.shutdown()
