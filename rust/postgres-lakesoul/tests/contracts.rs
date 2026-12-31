// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Single integration-test binary for the `postgres-lakesoul` contracts.
//!
//! Each contract used to be its own test target. Every target compiled the
//! heavyweight `support` harness, which dominated link time and was
//! non-cacheable (sccache cannot cache executables). Declaring the contracts
//! as modules of one binary compiles the harness once and links once.

mod support;

/// Metadata fault injection shared by the race and publication contracts: a
/// proxy that holds or drops metadata traffic, and trigger gates.
#[path = "support/metadata_faults.rs"]
mod metadata_faults;

/// Two-writer race runner shared by the race contracts.
#[path = "support/write_race.rs"]
mod write_race;

/// Raw wire client shared by the pipeline, portal and session lifecycle contracts.
#[path = "contracts/pipeline_wire.rs"]
mod pipeline_wire;

#[path = "contracts/acl_contract.rs"]
mod acl_contract;

#[path = "contracts/append_publication_contract.rs"]
mod append_publication_contract;

#[path = "contracts/bi_contract.rs"]
mod bi_contract;

#[path = "contracts/catalog_contract.rs"]
mod catalog_contract;

#[path = "contracts/cdc_rebase_race.rs"]
mod cdc_rebase_race;

#[path = "contracts/comment_contract.rs"]
mod comment_contract;

#[path = "contracts/commit_outcome_contract.rs"]
mod commit_outcome_contract;

#[path = "contracts/copy_contract.rs"]
mod copy_contract;

#[path = "contracts/ddl_contract.rs"]
mod ddl_contract;

#[path = "contracts/ddl_race_contract.rs"]
mod ddl_race_contract;

#[path = "contracts/delete_truncate_contract.rs"]
mod delete_truncate_contract;

#[path = "contracts/temp_table_contract.rs"]
mod temp_table_contract;

#[path = "contracts/detached_query_contract.rs"]
mod detached_query_contract;

#[path = "contracts/drop_race_contract.rs"]
mod drop_race_contract;

#[path = "contracts/dropped_identity_contract.rs"]
mod dropped_identity_contract;

#[path = "contracts/harness_cleanup_contract.rs"]
mod harness_cleanup_contract;

#[path = "contracts/index_catalog_contract.rs"]
mod index_catalog_contract;

#[path = "contracts/index_ddl_contract.rs"]
mod index_ddl_contract;

#[path = "contracts/text_maintenance_contract.rs"]
mod text_maintenance_contract;

#[path = "contracts/insert_contract.rs"]
mod insert_contract;

#[path = "contracts/insert_race_contract.rs"]
mod insert_race_contract;

#[path = "contracts/native_flush_commit_contract.rs"]
mod native_flush_commit_contract;

#[path = "contracts/ivm_contract.rs"]
mod ivm_contract;

#[path = "contracts/rbac_contract.rs"]
mod rbac_contract;

#[path = "contracts/rls_contract.rs"]
mod rls_contract;

#[path = "contracts/portal_lifetimes.rs"]
mod portal_lifetimes;

#[path = "contracts/read_snapshot_contract.rs"]
mod read_snapshot_contract;

#[path = "contracts/schema_contract.rs"]
mod schema_contract;

#[path = "contracts/search_path_contract.rs"]
mod search_path_contract;

#[path = "contracts/session_contract.rs"]
mod session_contract;

#[path = "contracts/snapshot_tag_contract.rs"]
mod snapshot_tag_contract;

#[path = "contracts/sql_compat.rs"]
mod sql_compat;

#[path = "contracts/storage_contract.rs"]
mod storage_contract;

#[path = "contracts/subscription_status_contract.rs"]
mod subscription_status_contract;

#[path = "contracts/time_travel_contract.rs"]
mod time_travel_contract;

#[path = "contracts/tls_contract.rs"]
mod tls_contract;

#[path = "contracts/tpch_contract.rs"]
mod tpch_contract;

#[path = "contracts/tpch_ivm_bench.rs"]
mod tpch_ivm_bench;

#[path = "contracts/transaction_contract.rs"]
mod transaction_contract;

#[path = "contracts/transaction_lock_contract.rs"]
mod transaction_lock_contract;

#[path = "contracts/type_contract.rs"]
mod type_contract;

#[path = "contracts/update_contract.rs"]
mod update_contract;

#[path = "contracts/version_moved_contract.rs"]
mod version_moved_contract;

#[path = "contracts/view_contract.rs"]
mod view_contract;

#[path = "contracts/writer_check_contract.rs"]
mod writer_check_contract;

#[path = "contracts/upsert_contract.rs"]
mod upsert_contract;

#[path = "contracts/vector_contract.rs"]
mod vector_contract;
