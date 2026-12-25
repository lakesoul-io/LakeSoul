# SPDX-FileCopyrightText: 2025 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Regression: vector-index configuration is validated before metadata.

create_table(vector_index=...) must reject configurations the explicit builder
cannot satisfy (no primary key, non-integer id, wrong vector column type or
dimension) before table metadata is created. Vector data writes are deferred
and never invoke a vector builder inline.
"""

from __future__ import annotations

import os
import shutil
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pytest

from lakesoul import LakeSoulCatalog

DIM = 8
NAMESPACE = "default"


def _catalog() -> LakeSoulCatalog:
    return LakeSoulCatalog(
        pg_url=os.environ.get(
            "LAKESOUL_PG_URL",
            "postgresql://lakesoul_test:lakesoul_test@localhost:5432/lakesoul_test",
        ),
        pg_username="lakesoul_test",
        pg_password="lakesoul_test",
        namespace=NAMESPACE,
    )


def _table_schema(
    *,
    pk_type: pa.DataType = pa.uint64(),
    vec_type: pa.DataType | None = None,
    vec_dim: int = DIM,
) -> pa.Schema:
    if vec_type is None:
        vec_type = pa.list_(pa.field("item", pa.float32()), vec_dim)
    return pa.schema(
        [
            pa.field("id", pk_type, False),
            pa.field("vec", vec_type, False),
        ]
    )


def _random_vectors_table(n_rows: int, dim: int = DIM) -> pa.Table:
    rng = np.random.default_rng(42)
    vectors = rng.random((n_rows, dim), dtype=np.float32)
    return pa.Table.from_arrays(
        [
            pa.array(range(n_rows), type=pa.uint64()),
            pa.FixedSizeListArray.from_arrays(
                pa.array(vectors.flatten(), type=pa.float32()), dim
            ),
        ],
        schema=_table_schema(),
    )


def _assert_not_created(cat: LakeSoulCatalog, name: str) -> None:
    assert name not in cat.list_tables(NAMESPACE), (
        f"table '{name}' was created despite invalid vector index config"
    )


def test_create_table_rejects_vector_index_without_primary_key(tmp_path) -> None:
    cat = _catalog()
    name = "vec_val_no_pk"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="primary key"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(),
                primary_keys=[],
                vector_index=[{"column": "vec", "dim": DIM}],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_accepts_string_primary_key(tmp_path) -> None:
    """Index keys are arrow-Row encoded, so non-integer keys are valid."""
    cat = _catalog()
    name = "vec_val_str_pk"
    path = str(tmp_path / name)
    schema = pa.schema(
        [
            pa.field("id", pa.string(), False),
            pa.field("vec", pa.list_(pa.field("item", pa.float32()), DIM), False),
        ]
    )
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        table = cat.create_table(
            name,
            path=f"file://{path}",
            schema=schema,
            primary_keys=["id"],
            vector_index=[{"column": "vec", "dim": DIM}],
        )
        assert table is not None
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_rejects_missing_vector_column(tmp_path) -> None:
    cat = _catalog()
    name = "vec_val_missing_col"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="not found"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(),
                primary_keys=["id"],
                vector_index=[{"column": "nope", "dim": DIM}],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_rejects_dim_mismatch(tmp_path) -> None:
    cat = _catalog()
    name = "vec_val_dim_mismatch"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="dim"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(),
                primary_keys=["id"],
                vector_index=[{"column": "vec", "dim": 768}],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_rejects_unsupported_total_bits(tmp_path) -> None:
    """RaBitQ widths 1..9 have estimator kernels; outside that range is rejected."""
    cat = _catalog()
    name = "vec_val_bad_bits"
    path = str(tmp_path / name)
    try:
        with pytest.raises(ValueError, match=r"total_bits must be in 1\.\.=9"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(),
                primary_keys=["id"],
                hash_bucket_num=2,
                vector_index=[
                    {"column": "vec", "dim": DIM, "nlist": 2, "total_bits": 10}
                ],
            )
    finally:
        try:
            cat.drop_table(name, NAMESPACE, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_create_table_accepts_narrow_rabitq_widths(tmp_path) -> None:
    """5-bit RaBitQ was enabled with the generic all-width estimators."""
    cat = _catalog()
    name = "vec_val_bits_five"
    path = str(tmp_path / name)
    try:
        cat.create_table(
            name,
            path=f"file://{path}",
            schema=_table_schema(),
            primary_keys=["id"],
            hash_bucket_num=2,
            vector_index=[{"column": "vec", "dim": DIM, "nlist": 2, "total_bits": 5}],
        )
    finally:
        try:
            cat.drop_table(name, NAMESPACE, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


def test_create_table_rejects_non_float32_vectors(tmp_path) -> None:
    cat = _catalog()
    name = "vec_val_f64"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="Float32"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(
                    vec_type=pa.list_(pa.field("item", pa.float64()), DIM)
                ),
                primary_keys=["id"],
                vector_index=[{"column": "vec", "dim": DIM}],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_rejects_scalar_vector_column(tmp_path) -> None:
    cat = _catalog()
    name = "vec_val_scalar"
    path = str(tmp_path / name)
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("vec", pa.float32(), False),
        ]
    )
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="FixedSizeList<Float32>"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=schema,
                primary_keys=["id"],
                vector_index=[{"column": "vec", "dim": DIM}],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_validates_properties_route(tmp_path) -> None:
    """The raw JSON properties route is validated just like vector_index=."""
    import json

    cat = _catalog()
    name = "vec_val_properties"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        with pytest.raises(ValueError, match="primary key"):
            cat.create_table(
                name,
                path=f"file://{path}",
                schema=_table_schema(),
                primary_keys=[],
                properties={
                    "vector_index_columns": json.dumps([{"column": "vec", "dim": DIM}])
                },
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


def test_create_table_valid_config_creates_and_explicit_build(tmp_path) -> None:
    """Happy path: valid config passes validation and explicit build publishes."""
    import glob

    cat = _catalog()
    name = "vec_val_ok"
    path = str(tmp_path / name)
    try:
        cat.drop_table(name, NAMESPACE, if_exists=True)
        table = cat.create_table(
            name,
            path=f"file://{path}",
            schema=_table_schema(),
            primary_keys=["id"],
            hash_bucket_num=2,
            vector_index=[{"column": "vec", "dim": DIM, "nlist": 2, "total_bits": 7}],
        )
        table.write_arrow(_random_vectors_table(16))
        # Deferred-only maintenance: the write no longer builds the index.
        assert not glob.glob(f"{path}/_vector_index/vec/**/*.seg", recursive=True)
        table.build_vector_index(column="vec")
        assert glob.glob(f"{path}/_vector_index/vec/**/*.seg", recursive=True), (
            "explicit build should publish the index"
        )
    finally:
        try:
            cat.drop_table(name, NAMESPACE, if_exists=True)
        except Exception:
            pass
        shutil.rmtree(path, ignore_errors=True)


@pytest.mark.parametrize("write_api", ["arrow", "daft"])
@pytest.mark.parametrize("format", ["parquet", "vortex", "vortex-compact"])
def test_sparse_write_preserves_omitted_vector_and_text_indexes(
    tmp_path, write_api: str, format: str
) -> None:
    """Omitted indexed values survive; text maintenance is deferred."""
    import daft

    from lakesoul import index as _index
    from lakesoul.daft import text_search, vector_search

    cat = _catalog()
    name = f"sparse_indexes_{uuid4().hex}"
    path = tmp_path / name
    vectors = _random_vectors_table(16)
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("vec", vectors.schema.field("vec").type),
            pa.field("body", pa.string()),
            pa.field("value", pa.int64()),
        ]
    )
    initial = pa.Table.from_arrays(
        [
            vectors.column("id"),
            vectors.column("vec"),
            pa.array(["apple pie"] + ["banana bread"] * 15),
            pa.array(range(16), type=pa.int64()),
        ],
        schema=schema,
    )
    table = cat.create_table(
        name,
        path=path.as_uri(),
        schema=schema,
        primary_keys=["id"],
        hash_bucket_num=1,
        vector_index=[{"column": "vec", "dim": DIM, "nlist": 2, "total_bits": 7}],
        text_index=[{"column": "body"}],
    )

    def write(data: pa.Table):
        if write_api == "arrow":
            return table.write_arrow(data, format=format)
        return table.write_daft(daft.from_arrow(data), format=format)

    def index_files(kind: str) -> dict[str, bytes]:
        return {
            str(file.relative_to(path)): file.read_bytes()
            for file in (path / f"_{kind}_index").rglob("*")
            if file.is_file()
        }

    def run_text_worker(result) -> None:
        """Simulate the deferred maintenance worker's text catch-up for a commit."""
        file_infos = list(result.files)
        for config in _index.table_index_configs(table, "text"):
            column = config["column"]
            column_files = [
                info for info in file_infos if column in info.existing_columns
            ]
            if column_files:
                _index.incremental_build_index(
                    "text", table=table, file_infos=column_files, column=column
                )

    try:
        result = write(initial)
        assert result.files
        assert all(
            set(file.existing_columns) == set(schema.names) for file in result.files
        )
        # Text maintenance is deferred: no text index is built inside the write.
        assert index_files("text") == {}
        table.build_vector_index(column="vec")
        run_text_worker(result)
        vector_files = index_files("vector")
        text_files = index_files("text")
        assert vector_files and text_files

        result = write(
            pa.table(
                {
                    "id": pa.array([0, 1], type=pa.uint64()),
                    "value": pa.array([100, 101], type=pa.int64()),
                }
            )
        )
        assert result.row_count == 2
        assert all(
            set(file.existing_columns) == {"id", "value"} for file in result.files
        )
        # No file carries ``body``, so deferred text maintenance leaves the
        # text index unchanged.
        assert index_files("text") == text_files
        run_text_worker(result)
        assert index_files("vector") == vector_files
        assert index_files("text") == text_files
        expected = initial.to_pylist()
        expected[0]["value"] = 100
        expected[1]["value"] = 101
        assert table.scan().to_arrow_table().sort_by("id").to_pylist() == expected

        nearest = (
            vector_search(
                table,
                expected[0]["vec"],
                top_k=1,
                nprobe=2,
                extra_columns=["value"],
                rerank="exact",
            )
            .collect()
            .to_arrow()
        )
        assert nearest.column("id").to_pylist() == [0]
        assert nearest.column("vec").to_pylist() == [expected[0]["vec"]]
        assert nearest.column("value").to_pylist() == [100]
        matches = (
            text_search(table, "apple", extra_columns=["value"]).collect().to_arrow()
        )
        assert matches.column("id").to_pylist() == [0]
        assert matches.column("body").to_pylist() == ["apple pie"]
        assert matches.column("value").to_pylist() == [100]

        # A text-only contribution carries no vector; the write commits data
        # only and deferred maintenance appends the new text delta.
        result = write(
            pa.table({"id": pa.array([0], type=pa.uint64()), "body": ["cherry tart"]})
        )
        assert index_files("text") == text_files
        run_text_worker(result)
        assert index_files("vector") == vector_files
        assert index_files("text") != text_files
        matches = text_search(table, "cherry").collect().to_arrow()
        assert matches.column("id").to_pylist() == [0]
        assert text_search(table, "apple").collect().to_arrow().num_rows == 0
        text_files = index_files("text")

        # A vector-only contribution must likewise update its own index, but the
        # update is deferred: publish it explicitly for this assertion.
        replacement = [-2.0] * DIM
        write(
            pa.table(
                {
                    "id": pa.array([1], type=pa.uint64()),
                    "vec": pa.array([replacement], type=schema.field("vec").type),
                }
            )
        )
        table.build_vector_index(column="vec")
        assert index_files("vector") != vector_files
        assert index_files("text") == text_files
        nearest = (
            vector_search(table, replacement, top_k=1, nprobe=2, rerank="exact")
            .collect()
            .to_arrow()
        )
        assert nearest.column("id").to_pylist() == [1]
        assert nearest.column("vec").to_pylist() == [replacement]
    finally:
        cat.drop_table(name, NAMESPACE, if_exists=True)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


def test_create_table_folds_mixed_case_vector_index_column(tmp_path) -> None:
    """A mixed-case schema field also works in the vector_index column name.

    Table/column identifiers are case-folded before the schema is stored; the
    index configuration must be folded the same way, otherwise create_table
    reports the column as missing even though the (folded) schema has it.
    """
    cat = _catalog()
    name = "vec_val_mixed_case_" + uuid4().hex[:8]
    path = str(tmp_path / name)
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("Vec", pa.list_(pa.field("item", pa.float32()), DIM), False),
        ]
    )
    try:
        table = cat.create_table(
            name,
            path=path,
            schema=schema,
            primary_keys=["ID"],
            vector_index=[
                {
                    "column": "Vec",
                    "dim": DIM,
                    "nlist": 8,
                    "total_bits": 7,
                    "metric": "L2",
                }
            ],
        )
        assert table.vector_index_columns == ("vec",)
        rng = np.random.default_rng(7)
        vectors = rng.random((20, DIM), dtype=np.float32)
        table.write_arrow(
            pa.record_batch(
                [
                    pa.array(range(20), type=pa.uint64()),
                    pa.FixedSizeListArray.from_arrays(
                        pa.array(vectors.flatten(), type=pa.float32()), DIM
                    ),
                ],
                schema=pa.schema(
                    [
                        pa.field("id", pa.uint64(), False),
                        pa.field(
                            "vec", pa.list_(pa.field("item", pa.float32()), DIM), False
                        ),
                    ]
                ),
            )
        )
        import time

        time.sleep(4)
        table.rebuild_vector_index()
        result = table.search(vectors[0], column="vec", top_k=5, rerank="exact")
        assert result.num_rows == 5
    finally:
        cat.drop_table(name, if_exists=True)
        shutil.rmtree(path, ignore_errors=True)


def test_recreate_vector_index_preserves_configuration(tmp_path) -> None:
    """Recreating an index keeps its metric/build parameters unless overridden."""
    cat = _catalog()
    name = "vec_recreate_preserve_" + uuid4().hex[:8]
    path = str(tmp_path / name)
    dim = 16
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), False),
        ]
    )
    try:
        table = cat.create_table(
            name,
            path=path,
            schema=schema,
            primary_keys=["id"],
            vector_index=[
                {
                    "column": "vec",
                    "dim": dim,
                    "nlist": 8,
                    "total_bits": 3,
                    "metric": "IP",
                    "rotator_type": "Matrix",
                    "seed": 7,
                    "use_faster_config": False,
                    "sample_per_centroid": 128,
                }
            ],
        )
        rng = np.random.default_rng(11)
        values = rng.random((20, dim), dtype=np.float32)
        table.write_arrow(
            pa.record_batch(
                [
                    pa.array(range(20), type=pa.uint64()),
                    pa.FixedSizeListArray.from_arrays(
                        pa.array(values.flatten(), type=pa.float32()), dim
                    ),
                ],
                schema=schema,
            )
        )
        import time

        time.sleep(4)
        table.rebuild_vector_index()
        before = table._vector_configs()[0]

        table.recreate_vector_index(column="vec", dim=dim)
        preserved = table._vector_configs()[0]
        assert preserved["metric"] == "IP", preserved
        assert preserved["total_bits"] == 3, preserved
        assert preserved["rotator_type"] == "Matrix", preserved
        assert preserved["seed"] == 7, preserved
        assert preserved["use_faster_config"] is False, preserved
        assert preserved["nlist"] == before["nlist"], preserved
        assert preserved["sample_per_centroid"] == 128, preserved

        table.recreate_vector_index(
            column="vec",
            dim=dim,
            nlist=8,
            metric="L2",
            total_bits=7,
            sample_per_centroid=256,
        )
        overridden = table._vector_configs()[0]
        assert overridden["metric"] == "L2", overridden
        assert overridden["total_bits"] == 7, overridden
        assert overridden["sample_per_centroid"] == 256, overridden
    finally:
        cat.drop_table(name, if_exists=True)
        shutil.rmtree(path, ignore_errors=True)


def test_create_table_rejects_matrix_rotator_with_unaligned_dim(tmp_path) -> None:
    """The Matrix rotator needs dim % 16 == 0; fail before build/panic."""
    cat = _catalog()
    name = "vec_val_matrix_dim_" + uuid4().hex[:8]
    path = str(tmp_path / name)
    dim = 8
    schema = pa.schema(
        [
            pa.field("id", pa.uint64(), False),
            pa.field("vec", pa.list_(pa.field("item", pa.float32()), dim), False),
        ]
    )
    try:
        with pytest.raises(ValueError, match="multiple of 16"):
            cat.create_table(
                name,
                path=path,
                schema=schema,
                primary_keys=["id"],
                vector_index=[
                    {
                        "column": "vec",
                        "dim": dim,
                        "nlist": 8,
                        "total_bits": 7,
                        "metric": "L2",
                        "rotator_type": "Matrix",
                    }
                ],
            )
        _assert_not_created(cat, name)
        with pytest.raises(ValueError, match="rotator_type"):
            cat.create_table(
                name,
                path=path,
                schema=schema,
                primary_keys=["id"],
                vector_index=[
                    {
                        "column": "vec",
                        "dim": dim,
                        "nlist": 8,
                        "total_bits": 7,
                        "metric": "L2",
                        "rotator_type": "Bogus",
                    }
                ],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, if_exists=True)
        shutil.rmtree(path, ignore_errors=True)


def test_create_table_sample_per_centroid_default_and_custom(tmp_path) -> None:
    """sample_per_centroid defaults to 64 and is accepted in declarations."""
    cat = _catalog()
    default_name = "vec_val_sample_default_" + uuid4().hex[:8]
    custom_name = "vec_val_sample_custom_" + uuid4().hex[:8]
    default_path = str(tmp_path / default_name)
    custom_path = str(tmp_path / custom_name)
    try:
        default_table = cat.create_table(
            default_name,
            path=default_path,
            schema=_table_schema(),
            primary_keys=["id"],
            vector_index=[{"column": "vec", "dim": DIM, "nlist": 2}],
        )
        assert default_table._vector_configs()[0]["sample_per_centroid"] == 64

        custom_table = cat.create_table(
            custom_name,
            path=custom_path,
            schema=_table_schema(),
            primary_keys=["id"],
            vector_index=[
                {
                    "column": "vec",
                    "dim": DIM,
                    "nlist": 2,
                    "sample_per_centroid": 128,
                }
            ],
        )
        assert custom_table._vector_configs()[0]["sample_per_centroid"] == 128
    finally:
        cat.drop_table(default_name, if_exists=True)
        cat.drop_table(custom_name, if_exists=True)
        shutil.rmtree(default_path, ignore_errors=True)
        shutil.rmtree(custom_path, ignore_errors=True)


@pytest.mark.parametrize("value", [0, 4097])
def test_create_table_rejects_bad_sample_per_centroid(tmp_path, value: int) -> None:
    """sample_per_centroid must be in 1..=4096."""
    cat = _catalog()
    name = "vec_val_bad_sample_" + uuid4().hex[:8]
    path = str(tmp_path / name)
    try:
        with pytest.raises(ValueError, match="sample_per_centroid"):
            cat.create_table(
                name,
                path=path,
                schema=_table_schema(),
                primary_keys=["id"],
                vector_index=[
                    {
                        "column": "vec",
                        "dim": DIM,
                        "nlist": 2,
                        "sample_per_centroid": value,
                    }
                ],
            )
        _assert_not_created(cat, name)
    finally:
        cat.drop_table(name, if_exists=True)
        shutil.rmtree(path, ignore_errors=True)


def test_build_vector_index_accepts_sample_per_centroid_override(tmp_path) -> None:
    """The explicit build override reaches the native shard builder."""
    cat = _catalog()
    name = "vec_val_build_sample_" + uuid4().hex[:8]
    path = str(tmp_path / name)
    try:
        table = cat.create_table(
            name,
            path=path,
            schema=_table_schema(),
            primary_keys=["id"],
            vector_index=[{"column": "vec", "dim": DIM, "nlist": 2}],
        )
        table.write_arrow(_random_vectors_table(32), format="parquet")
        result = table.build_vector_index(column="vec", sample_per_centroid=128)
        assert result["status"] == "ok", result
        # The override is one-shot; the table declaration keeps its default.
        assert table._vector_configs()[0]["sample_per_centroid"] == 64
    finally:
        cat.drop_table(name, if_exists=True)
        shutil.rmtree(path, ignore_errors=True)
