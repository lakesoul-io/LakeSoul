// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Fail-closed authorization for the native vector batch table functions.
//!
//! `lakesoul_vector_search_batch` and `..._from_table` resolve their target
//! through the session catalog, but the provider they return scans the table
//! in the physical plan. Row and column rules are logical-plan rules, so they
//! never see that scan. Without this guard a caller could use the functions to
//! read the primary keys and vector distances of rows hidden by RLS, or to use
//! a vector column that column grants withhold.
//!
//! The guard is deliberately stricter than a normal `SELECT`: it requires
//! table-level read access, so a column-only grant cannot use these functions
//! at all. The ordinary `ORDER BY vec <-> ...` path stays on the logical scan
//! and keeps the finer-grained column checks.

use std::sync::Arc;

use datafusion::common::TableReference;
use datafusion::error::{DataFusionError, Result};
use lakesoul_datafusion::udf::vector_batch::VectorBatchGuard;
use lakesoul_metadata::PUBLIC_PG_SCHEMA;

use crate::policy_rules::{AclError, PolicySession};

#[derive(Debug)]
pub(crate) struct PgVectorBatchGuard {
    policy: Arc<PolicySession>,
}

impl PgVectorBatchGuard {
    pub(crate) fn new(policy: Arc<PolicySession>) -> Self {
        Self { policy }
    }
}

impl VectorBatchGuard for PgVectorBatchGuard {
    fn authorize(&self, table: &str, _columns: &[&str]) -> Result<()> {
        let reference = TableReference::parse_str(table);
        // The ACL view is loaded for the connection's namespace. A
        // three-part name for another database cannot be checked here; fail
        // closed rather than let the inner catalog resolve it unchecked.
        if let Some(catalog) = reference.catalog()
            && catalog != self.policy.database
        {
            return Err(not_visible(table));
        }
        let schema = reference.schema().unwrap_or(PUBLIC_PG_SCHEMA);
        let bare = reference.table();
        let view = self.policy.view();
        let Some(access) =
            view.effective_table_access_in_schema(&self.policy.database, schema, bare)
        else {
            return Err(not_visible(table));
        };
        if !access.is_visible() {
            return Err(not_visible(table));
        }
        if access.subject_to_rls() {
            return Err(DataFusionError::External(Box::new(
                AclError::RlsUnsupported(bare.to_string()),
            )));
        }
        if !access.privilege.can_read() {
            return Err(DataFusionError::External(Box::new(AclError::TableDenied(
                bare.to_string(),
            ))));
        }
        Ok(())
    }
}

fn not_visible(table: &str) -> DataFusionError {
    DataFusionError::External(Box::new(AclError::TableNotVisible(table.to_string())))
}
