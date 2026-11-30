# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Real dlt pipeline against postgres-lakesoul.

The baseline certifies the two modes that fit the current write contract:
append (including dlt's CSV loader, which uses COPY) and replace (dlt's default
replace strategy). dlt's merge disposition is intentionally not claimed:
it uses MERGE INTO and staging/temporary tables, which the server does not
implement yet.
"""

from __future__ import annotations

import os

import dlt
import psycopg2
from dlt.destinations import postgres

DSN = os.environ["DLT_PG_DSN"]
TABLE = os.environ["DLT_TABLE"]
PIPELINES_DIR = os.environ["DLT_PIPELINES_DIR"]

# dlt normally sends its whole schema update as one simple-query message. The
# wire front end refuses DDL in multi-statement batches because LakeSoul table
# metadata is published immediately and cannot be rolled back. Telling dlt to
# execute statements one at a time is a supported destination capability; the
# page records this requirement. `create_indexes=False` avoids dlt's UNIQUE
# index creation, which is outside the supported index surface.
destination = postgres(
    credentials=DSN,
    create_indexes=False,
    supports_multiple_statements=False,
)

pipeline = dlt.pipeline(
    pipeline_name=f"client_compat_{TABLE}",
    destination=destination,
    dataset_name="public",
    pipelines_dir=PIPELINES_DIR,
)


def count_rows() -> int:
    with psycopg2.connect(DSN) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT count(*) FROM public."{TABLE}"')
            return cursor.fetchone()[0]


def values() -> list[tuple[int, str]]:
    with psycopg2.connect(DSN) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT id, val FROM public."{TABLE}" ORDER BY id')
            return [(row[0], row[1]) for row in cursor.fetchall()]


def target_formats(info: dlt.LoadInfo) -> set[str]:
    return {
        job.job_file_info.file_format
        for package in info.load_packages
        for jobs in package.jobs.values()
        for job in jobs
        if job.job_file_info.table_name == TABLE
    }


append_rows = [
    {"id": 1, "val": "one"},
    {"id": 2, "val": "two"},
]
append_info = pipeline.run(
    append_rows,
    table_name=TABLE,
    write_disposition="append",
    loader_file_format="insert_values",
)
assert target_formats(append_info) == {"insert_values"}, target_formats(append_info)
print(
    f"dlt target formats for insert_values append: {sorted(target_formats(append_info))}"
)
assert count_rows() == 2, values()

pipeline.run(
    [{"id": 3, "val": "three"}],
    table_name=TABLE,
    write_disposition="append",
    loader_file_format="insert_values",
)
assert count_rows() == 3, values()

pipeline.run(
    [{"id": 9, "val": "replaced"}],
    table_name=TABLE,
    write_disposition="replace",
    loader_file_format="insert_values",
)
assert count_rows() == 1, values()
assert values() == [(9, "replaced")], values()

# The CSV loader takes dlt's COPY path (`COPY ... FROM STDIN WITH (FORMAT
# CSV, ...)`), not the INSERT path.
csv_info = pipeline.run(
    [{"id": 10, "val": "csv-one"}, {"id": 11, "val": "csv-two"}],
    table_name=TABLE,
    write_disposition="append",
    loader_file_format="csv",
)
assert target_formats(csv_info) == {"csv"}, target_formats(csv_info)
print(f"dlt target formats for csv append: {sorted(target_formats(csv_info))}")
assert count_rows() == 3, values()
assert values() == [(9, "replaced"), (10, "csv-one"), (11, "csv-two")], values()

print("PASS case=dlt-postgres append=insert,replace,csv rows=3 dataset=public")
