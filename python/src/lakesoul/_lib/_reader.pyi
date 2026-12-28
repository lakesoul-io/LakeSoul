import pyarrow

def _sync_reader(
    batch_size: int,
    thread_num: int,
    schema: pyarrow.Schema,
    file_urls: list[str],
    primary_keys: list[str],
    partition_info: list[tuple[str, str]],
    oss_conf: list[tuple[str, str]],
    partition_schema: pyarrow.Schema | None = None,
    filter: bytes | None = None,
    options: list[tuple[str, str]] | None = None,
    file_exist_cols: dict[str, list[str]] | None = None,
) -> pyarrow.RecordBatchReader: ...
def _one_reader(
    batch_size: int,
    thread_num: int,
    schema: pyarrow.Schema,
    file_urls: list[list[str]],
    primary_keys: list[list[str]],
    partition_info: list[list[tuple[str, str]]],
    oss_conf: list[tuple[str, str]],
    partition_schema: pyarrow.Schema | None = None,
    filter: bytes | None = None,
    options: list[tuple[str, str]] | None = None,
    file_exist_cols: dict[str, list[str]] | None = None,
) -> pyarrow.RecordBatchReader: ...
