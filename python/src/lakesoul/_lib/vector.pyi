from collections.abc import Mapping, Sequence
from typing import TypedDict

import pyarrow as pa

class VectorIndexConfig(TypedDict):
    """A parsed entry of the ``vector_index_columns`` table property."""

    column: str
    dim: int
    nlist: int
    sample_per_centroid: int
    total_bits: int
    metric: str
    rotator_type: str
    seed: int
    use_faster_config: bool
    rebuild_mode: str
    max_delta_ratio: float

def parse_vector_index_configs(value: str) -> list[VectorIndexConfig]: ...
def build_shard_vector_index(
    store_config: Mapping[str, str],
    file_paths: list[str],
    pk_columns: list[str],
    vector_column: str,
    dim: int,
    nlist: int = 256,
    total_bits: int = 7,
    metric: str = "L2",
    rotator_type: str = "FhtKac",
    seed: int = 42,
    use_faster_config: bool = True,
    sample_per_centroid: int = 64,
    rebuild_mode: str = "auto",
    max_delta_ratio: float = 1.0,
    shard_max_delta_ratio: float = 0.1,
    table_id: str | None = None,
) -> str: ...
def rebuild_shard_vector_index(
    store_config: Mapping[str, str],
    file_paths: list[str],
    pk_columns: list[str],
    vector_column: str,
    dim: int,
    nlist: int = 256,
    total_bits: int = 7,
    metric: str = "L2",
    rotator_type: str = "FhtKac",
    seed: int = 42,
    use_faster_config: bool = True,
    sample_per_centroid: int = 64,
    rebuild_mode: str = "auto",
    max_delta_ratio: float = 1.0,
    shard_max_delta_ratio: float = 0.1,
    table_id: str | None = None,
) -> str: ...

def mark_vector_index_available(
    table_name: str,
    available: bool = True,
    namespace: str | None = None,
) -> None: ...

def estimate_vector_index_bytes(
    shard_vector_counts: Sequence[int],
    dim: int,
    total_bits: int,
    nlist: int,
    key_bytes: int,
    delta_ratio: float = 0.1,
) -> dict: ...

def estimate_vector_key_bytes(
    schema: pa.Schema, pk_columns: Sequence[str]
) -> int | None: ...
