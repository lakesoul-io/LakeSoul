-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Immutable source evidence for one vector index commit. Existing commits are
-- intentionally not backfilled: absent evidence is unknown, never fast-path
-- eligibility. Publish only with the derived index commit after checking the
-- existing source schema/epoch/file order. Native data publication is unchanged.
create table if not exists index_source_snapshot
(
    commit_id                bigint primary key
                             references index_commit (commit_id) on delete cascade,
    table_id                 text not null check (length(table_id) > 0),
    partition_desc           text not null,
    column_name              text not null check (length(column_name) > 0),
    bucket_id                bigint not null check (bucket_id between 0 and 4294967295),
    source_partition_version integer not null check (source_partition_version >= 0),
    index_epoch              bigint not null check (index_epoch >= 0),
    schema_identity          text not null check (length(schema_identity) > 0),
    codebook_id              text not null check (length(codebook_id) > 0),
    protocol_version         integer not null check (protocol_version in (1, 2)),
    -- No default: only a trusted row-visibility-aware publisher can assert this.
    visibility_complete      boolean not null,
    proof                    jsonb not null check (jsonb_typeof(proof) = 'object'),
    table_guard              bytea
);

-- Old proofs without a guard stay ineligible until republished and validated.
alter table index_source_snapshot add column if not exists table_guard bytea;

create index if not exists index_source_snapshot_source_index
    on index_source_snapshot (table_id, partition_desc, source_partition_version, index_epoch);
