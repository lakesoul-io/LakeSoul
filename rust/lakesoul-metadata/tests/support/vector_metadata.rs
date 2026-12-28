// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Deployment DDL used by tests with a transaction-private metadata schema.

const RELEASE_MIGRATION: &str =
    include_str!("../../../../script/metadata-migrations/V4000001__release_4_1_0.sql");

pub(crate) fn source_and_queue_ddl() -> &'static str {
    migration_section(
        "-- Consolidated V4000003__vector_maintenance.sql",
        "-- Consolidated V4000005__vector_source_visibility_v2.sql",
    )
}

pub(crate) fn security_ddl() -> &'static str {
    migration_section(
        "-- Consolidated V4000006__vector_metadata_security.sql",
        "-- Consolidated V4000007__vector_gc_registry.sql",
    )
}

/// DDL for the internal per-column text maintenance queue consolidated into
/// V4000001 while 4.1 remains unreleased.
#[allow(dead_code)]
pub(crate) fn text_queue_ddl() -> &'static str {
    migration_section(
        "-- Consolidated V4000002__text_maintenance_queue.sql",
        "-- Consolidated V4000003__vector_maintenance.sql",
    )
}

fn migration_section(start: &str, end: &str) -> &'static str {
    RELEASE_MIGRATION
        .split_once(start)
        .unwrap_or_else(|| panic!("missing migration section {start}"))
        .1
        .split_once(end)
        .unwrap_or_else(|| panic!("missing migration section {end}"))
        .0
}
