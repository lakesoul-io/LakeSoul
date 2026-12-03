// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Foreign and external sources of an incremental view.
//!
//! A foreign table (ADBC FDW) or an external file table has no LakeSoul
//! metadata, no partition versions and no changelog.  An incremental view may
//! still join one, but only as the **right side of a `LEFT JOIN`**: the view
//! refreshes when its keyed (LakeSoul) sources change, reads the external
//! table at refresh time, and never retracts its output rows because the
//! external content changed.  See [`ViewSpec::ExternalJoin`].
//!
//! The embedder installs an [`ExternalSourceResolver`] on the runtime config
//! so this crate stays free of federation types.  The persisted spec carries
//! the declared schema, the declared unique keys (if any) and a stable,
//! credential-free fingerprint; the provider itself is resolved at refresh
//! time through the same resolver.

use std::fmt::Debug;
use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::functions::string::expr_fn::{concat, octet_length};
use datafusion::logical_expr::{Cast, when};
use datafusion::prelude::{DataFrame, Expr, SessionContext, col, lit};
use futures::future::BoxFuture;

use crate::error::Result;
use crate::table::{IvmTable, internal_file_format};

/// A persisted description of one external source of a view.
///
/// The identity is stable per `(database, local name)`: renaming the foreign
/// table or pointing it at another remote object changes the definition hash
/// and rebuilds the view.  `schema` is the declared column list and
/// `unique_keys` the declared unique key (which may be empty; the join does
/// not require uniqueness).  `fingerprint` is the embedder's stable, non
/// secret description of the remote object, so re-pointing a foreign table at
/// different data is detected as a definition change.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExternalSourceSpec {
    /// The namespace the foreign table lives in (the endpoint's database).
    pub database: String,
    /// The local name of the foreign table.
    pub name: String,
    /// The declared schema of the foreign table.
    pub schema: SchemaRef,
    /// The declared unique key of the remote table, when the embedder knows
    /// one.  Join keys equal to this key let the view key its output by the
    /// fact row alone; otherwise the output materializes a per-match row
    /// identity.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unique_keys: Vec<String>,
    /// The backend kind (`adbc`, `external_file`, ...), for display.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    /// A stable, credential-free fingerprint of the remote object.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fingerprint: String,
}

impl ExternalSourceSpec {
    /// The stable synthetic table id this source carries in view specs.
    ///
    /// LakeSoul table ids are `table_<uuid>`; this prefix cannot collide.
    pub fn table_id(&self) -> String {
        format!("external:{}:{}", self.database, self.name)
    }

    /// The name shown in inventories and error messages.
    pub fn display_name(&self) -> String {
        format!("{}.{}", self.database, self.name)
    }

    /// Whether a lookup on these join keys matches at most one external row.
    pub fn unique_for(&self, join_keys: &[String]) -> bool {
        if self.unique_keys.is_empty() {
            return false;
        }
        let mut declared = self.unique_keys.clone();
        declared.sort();
        declared.dedup();
        let mut keys = join_keys.to_vec();
        keys.sort();
        keys.dedup();
        declared == keys
    }

    /// The synthetic [`IvmTable`] descriptor the analyzer and the view schema
    /// helpers read.  The table has no LakeSoul metadata behind it; refresh
    /// paths that open it must go through the resolver instead.
    pub fn ivm_table(&self) -> IvmTable {
        IvmTable {
            table_id: self.table_id(),
            table_name: self.name.clone(),
            namespace: self.database.clone(),
            domain: "public".to_string(),
            creator: String::new(),
            table_path: String::new(),
            schema: self.schema.clone(),
            primary_keys: self.unique_keys.clone(),
            range_partition_columns: Vec::new(),
            internal_columns: Vec::new(),
            bucket_columns: Vec::new(),
            hash_bucket_num: "1".to_string(),
            cdc_column: None,
            file_format: internal_file_format(),
            allow_fallback: false,
        }
    }
}

/// Resolves the external sources a view reads.
///
/// `describe` is called for every relation an incremental statement reads;
/// returning `Some` makes the relation an external source (a foreign table
/// shadows a same-named LakeSoul table, matching the endpoint's catalog).
/// `provider` opens the scan provider at refresh time.
pub trait ExternalSourceResolver: Send + Sync + Debug {
    /// Describe a relation when it is an external source.
    fn describe<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<ExternalSourceSpec>>>;

    /// Open the scan provider of a persisted source.
    fn provider<'a>(
        &'a self,
        source: &'a ExternalSourceSpec,
    ) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>>;
}

/// A resolver that knows no external sources; the embedder's default when it
/// has none installed.
#[derive(Debug)]
pub struct NoExternalSourceResolver;

impl ExternalSourceResolver for NoExternalSourceResolver {
    fn describe<'a>(
        &'a self,
        _namespace: &'a str,
        _name: &'a str,
    ) -> BoxFuture<'a, Result<Option<ExternalSourceSpec>>> {
        Box::pin(async { Ok(None) })
    }

    fn provider<'a>(
        &'a self,
        source: &'a ExternalSourceSpec,
    ) -> BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            Err(rootcause::report!(
                "external table {} has no resolver installed in this process",
                source.display_name()
            ))
        })
    }
}

/// The resolver to use; the running statement's override, the embedder's
/// install, or the no-op default.
pub(crate) fn resolver() -> Arc<dyn ExternalSourceResolver> {
    if let Ok(resolver) = crate::runtime::EXECUTOR_EXTERNAL_SOURCE.try_with(Clone::clone)
    {
        return resolver;
    }
    crate::config::external_source_resolver()
        .unwrap_or_else(|| Arc::new(NoExternalSourceResolver))
}

/// The hidden column holding a matched external row's identity when the join
/// is not unique: the full row encoded as a deterministic, collision-free
/// string.  The all-NULL unmatched row encodes as `n...n`.
pub const IVM_EXT_ID_COLUMN: &str = "__ivm_ext_id";

/// The identity expression of one external row over its frame columns.
pub fn external_row_identity_expr(columns: &[String]) -> Result<Expr> {
    let mut parts = Vec::with_capacity(columns.len());
    for column in columns {
        let value = col(column.as_str());
        let text = Expr::Cast(Cast::new(Box::new(value.clone()), DataType::Utf8));
        let length = octet_length(text.clone());
        let length = Expr::Cast(Cast::new(Box::new(length), DataType::Utf8));
        let encoded = concat(vec![lit("v"), length, lit(":"), text]);
        parts.push(when(value.is_null(), lit("n")).otherwise(encoded)?);
    }
    Ok(concat(parts).alias(IVM_EXT_ID_COLUMN))
}

/// Scan an external table through its provider.
///
/// The scan runs in `context`, which must be the local refresh session: the
/// provider carries its own connection/store settings and the coordinator is
/// the only place where the resolver is guaranteed to be installed.
///
/// DataFusion caches a `ListingTable`'s file list in the session runtime env
/// (enabled by default, 1 MiB).  A refresh session's runtime env is shared by
/// every refresh of the process, so a cached listing from an earlier refresh
/// would hide files added since — and the whole point of an external source is
/// that its content is read at refresh time.  The refresh session is
/// IVM-dedicated, so dropping its listing cache before the scan is safe; the
/// external content is listed again instead of served from a stale snapshot.
pub(crate) fn external_scan_frame(
    context: &SessionContext,
    provider: Arc<dyn TableProvider>,
) -> Result<DataFrame> {
    if let Some(cache) = context.runtime_env().cache_manager.get_list_files_cache() {
        cache.clear();
    }
    Ok(context.read_table(provider)?)
}

/// The empty schema frame of an external right side with no match.
pub(crate) fn empty_external_frame(
    context: &SessionContext,
    schema: &SchemaRef,
) -> Result<DataFrame> {
    let batches = Vec::new();
    let mem = datafusion::datasource::MemTable::try_new(schema.clone(), vec![batches])?;
    let empty = crate::external::external_scan_frame(context, Arc::new(mem))?;
    Ok(empty)
}

/// Validate that a declared unique key is a set of real columns.
pub fn validate_unique_keys(spec: &ExternalSourceSpec) -> Result<()> {
    if spec.unique_keys.is_empty() {
        return Ok(());
    }
    for key in &spec.unique_keys {
        if spec.schema.field_with_name(key).is_err() {
            return Err(rootcause::report!(
                "external table {}: declared unique key {key:?} is not a column",
                spec.display_name()
            ));
        }
    }
    Ok(())
}
