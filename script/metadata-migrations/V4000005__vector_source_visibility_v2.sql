-- SPDX-FileCopyrightText: 2026 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- This upgrade changes only the optional vector source-proof table.
-- V2 publishers refuse suffix-only visibility for unknown/partial column files.
-- Old V1 rows remain stored for compatibility but V2 readers treat them as
-- unproved until an independent vector rebuild republishes current evidence.
alter table index_source_snapshot
    drop constraint if exists index_source_snapshot_protocol_version_check;
alter table index_source_snapshot
    add constraint index_source_snapshot_protocol_version_check
    check (protocol_version in (1, 2));
