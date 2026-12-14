// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Per-connection view of table/namespace ACLs.
//!
//! The metadata database is authoritative; the pg-wire server keeps one
//! refreshable [`AclEntry`] per `(user, domain)` and consults it for catalog
//! visibility and write checks. Direct metadata connections (Spark/Flink/
//! Python) are enforced by the SQL RLS functions in `meta_rbac_init.sql`, not
//! by this module.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::prelude::SessionContext;
use datafusion_postgres::QueryHook;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::acl::{AclView, ColumnPrivilegeKind, SchemaAccess, TableAccess};
use parking_lot::{Mutex, RwLock};
use pgwire::api::ClientInfo;
use pgwire::api::results::Response;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use tokio::sync::Mutex as AsyncMutex;

use crate::pg_error::user_error;
use crate::server::ConnectionSession;

pub(crate) const UNDEFINED_TABLE: &str = "42P01";
pub(crate) const INSUFFICIENT_PRIVILEGE: &str = "42501";

/// How often an idle session refreshes its ACL view when it runs a statement.
const ACL_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// One user's ACL view, shared by every connection of that user/domain pair.
pub(crate) struct AclEntry {
    client: MetaDataClientRef,
    user: String,
    domains: Vec<String>,
    interval: Duration,
    view: RwLock<Arc<AclView>>,
    /// Fingerprint of [`Self::view`], used to tell the connection whether a
    /// refresh changed visibility and prepared plans must be replanned.
    fingerprint: Mutex<Option<u64>>,
    /// Monotonic version of the published view. Unlike the local `changed`
    /// flag of a refresh, this is visible to every connection sharing the
    /// entry, so a prepared plan can detect a revoke performed by a peer.
    version: AtomicU64,
    refreshed_at: Mutex<Option<Instant>>,
    refresh_lock: AsyncMutex<()>,
}

impl std::fmt::Debug for AclEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AclEntry")
            .field("user", &self.user)
            .field("domains", &self.domains)
            .finish_non_exhaustive()
    }
}

impl AclEntry {
    fn new(client: MetaDataClientRef, user: String, domains: Vec<String>) -> Self {
        Self {
            client,
            user,
            domains,
            interval: ACL_REFRESH_INTERVAL,
            view: RwLock::new(Arc::new(AclView::default())),
            fingerprint: Mutex::new(None),
            version: AtomicU64::new(0),
            refreshed_at: Mutex::new(None),
            refresh_lock: AsyncMutex::new(()),
        }
    }

    pub(crate) fn view(&self) -> Arc<AclView> {
        Arc::clone(&self.view.read())
    }

    /// Version of the currently published view. Prepared statements record
    /// this at plan time and compare it again at execute time.
    pub(crate) fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    pub(crate) async fn live_table_access_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> lakesoul_metadata::Result<Option<TableAccess>> {
        AclView::load_table(
            &self.client,
            &self.user,
            &self.domains,
            namespace,
            schema,
            table,
        )
        .await
    }

    /// Whether a direct file read of `path` would bypass row or column
    /// restrictions for the domain this connection acts in.
    pub(crate) async fn direct_access_restricted_by_path(
        &self,
        path: &str,
        domain: &str,
    ) -> lakesoul_metadata::Result<Option<bool>> {
        // A foreign table may name a directory with a trailing slash while
        // `table_path_id` stores the root without one (or vice versa). Check
        // both spellings and fail closed if either resolves to a restricted
        // table.
        let trimmed = path.trim_end_matches('/');
        let mut found = None;
        for candidate in [path, trimmed] {
            if candidate.is_empty() {
                continue;
            }
            match self
                .client
                .direct_access_restricted_by_path(candidate, &self.user, domain)
                .await?
            {
                Some(true) => return Ok(Some(true)),
                Some(false) => found = Some(false),
                None => {}
            }
        }
        Ok(found)
    }

    fn is_fresh(&self) -> bool {
        self.refreshed_at
            .lock()
            .is_some_and(|at| at.elapsed() < self.interval)
    }

    /// Refresh when the view is older than [`ACL_REFRESH_INTERVAL`]. Returns
    /// whether the visible privileges changed.
    pub(crate) async fn refresh_if_stale(&self) -> lakesoul_metadata::Result<bool> {
        if self.is_fresh() {
            return Ok(false);
        }
        self.refresh().await
    }

    /// Reload the view. Returns whether the visible privileges changed.
    pub(crate) async fn refresh(&self) -> lakesoul_metadata::Result<bool> {
        let _guard = self.refresh_lock.lock().await;
        let view = AclView::load(&self.client, &self.user, &self.domains).await?;
        let fingerprint = view.fingerprint();
        let changed = {
            let mut stored = self.fingerprint.lock();
            let changed = *stored != Some(fingerprint);
            // Publish the view before the new fingerprint: a concurrent reader
            // must never pair a new fingerprint with the old visibility.
            *self.view.write() = Arc::new(view);
            *stored = Some(fingerprint);
            changed
        };
        if changed {
            self.version.fetch_add(1, Ordering::SeqCst);
        }
        *self.refreshed_at.lock() = Some(Instant::now());
        Ok(changed)
    }
}

/// Shared cache keyed by user and domain set.
#[derive(Debug)]
pub(crate) struct AclCache {
    client: MetaDataClientRef,
    entries: Mutex<HashMap<String, Arc<AclEntry>>>,
}

impl AclCache {
    pub(crate) fn new(client: MetaDataClientRef) -> Self {
        Self {
            client,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn get_or_load(
        &self,
        user: &str,
        domains: &[String],
    ) -> lakesoul_metadata::Result<Arc<AclEntry>> {
        let key = format!("{user}\u{1f}{}", domains.join("\u{1f}"));
        let existing = self.entries.lock().get(&key).cloned();
        if let Some(entry) = existing {
            // A new connection must observe grants made since the cached entry
            // was built; existing sessions still use the short TTL refresh.
            let _ = entry.refresh().await?;
            return Ok(entry);
        }
        let entry = Arc::new(AclEntry::new(
            Arc::clone(&self.client),
            user.to_string(),
            domains.to_vec(),
        ));
        let _ = entry.refresh().await?;
        self.entries.lock().insert(key, Arc::clone(&entry));
        Ok(entry)
    }
}

/// The ACL extension installed on every pg-wire session.
#[derive(Debug)]
pub(crate) struct PgAclSession {
    pub acl: RwLock<Arc<AclEntry>>,
    /// Metadata client used to load a fresh ACL entry after `SET ROLE`.
    pub(crate) client: MetaDataClientRef,
    /// The domains carried by the session token. `SET ROLE` keeps the token
    /// domains (a role is a user identity, not a domain selector).
    pub(crate) domains: Vec<String>,
    /// The domain new tables are created in and the only domain a client may
    /// write to. `None` keeps the pre-cluster-domain behaviour (the token's
    /// domain).
    pub cluster_domain: Option<String>,
    /// Pending DDL of the connection's transaction block, for tables that are
    /// not visible to the published ACL view yet.
    pub transaction: crate::transaction::SharedTransaction,
}

impl PgAclSession {
    pub(crate) fn entry(&self) -> Arc<AclEntry> {
        Arc::clone(&self.acl.read())
    }

    pub(crate) fn view(&self) -> Arc<AclView> {
        self.entry().view()
    }

    pub(crate) fn set_entry(&self, entry: Arc<AclEntry>) {
        *self.acl.write() = entry;
    }

    pub(crate) async fn live_table_access_in_schema(
        &self,
        namespace: &str,
        schema: &str,
        table: &str,
    ) -> lakesoul_metadata::Result<Option<TableAccess>> {
        self.entry()
            .live_table_access_in_schema(namespace, schema, table)
            .await
    }

    pub(crate) async fn direct_access_restricted_by_path(
        &self,
        path: &str,
        domain: &str,
    ) -> lakesoul_metadata::Result<Option<bool>> {
        self.entry()
            .direct_access_restricted_by_path(path, domain)
            .await
    }

    /// Build and load the ACL entry for the role selected by `SET ROLE`.
    pub(crate) async fn switch_user(
        &self,
        user: &str,
    ) -> lakesoul_metadata::Result<Arc<AclEntry>> {
        let entry = Arc::new(AclEntry::new(
            Arc::clone(&self.client),
            user.to_string(),
            self.domains.clone(),
        ));
        entry.refresh().await?;
        Ok(entry)
    }
}

pub(crate) fn pg_acl(session: &SessionContext) -> Option<Arc<PgAclSession>> {
    session.state().config().get_extension::<PgAclSession>()
}

/// Require write access to a federation foreign table. Foreign tables are not
/// in `table_info`, so their domain/creator live in the federation metadata and
/// use the same default rule as LakeSoul tables.
pub(crate) async fn require_foreign_table_write(
    session: &SessionContext,
    database: &str,
    table: &str,
) -> PgWireResult<()> {
    let Some(federation) = session
        .state()
        .config()
        .get_extension::<crate::federation::PgFederationSession>()
    else {
        // Non-RBAC sessions keep the legacy federation behaviour.
        return Ok(());
    };
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    match federation.runtime.foreign_table_privilege(
        database,
        table,
        &federation.user,
        federation.domain.as_deref(),
        Some(&acl.view()),
    ) {
        lakesoul_metadata::acl::Privilege::Write => Ok(()),
        lakesoul_metadata::acl::Privilege::Read => Err(user_error(
            INSUFFICIENT_PRIVILEGE,
            format!("permission denied for foreign table {table}"),
        )),
        lakesoul_metadata::acl::Privilege::None => Err(user_error(
            UNDEFINED_TABLE,
            format!("relation \"{table}\" does not exist"),
        )),
    }
}

fn insufficient(table: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        INSUFFICIENT_PRIVILEGE.to_string(),
        format!("permission denied for table {table}"),
    )))
}

fn invisible(table: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        UNDEFINED_TABLE.to_string(),
        format!("relation \"{table}\" does not exist"),
    )))
}

fn write_domain_allows(acl: &PgAclSession, access: &TableAccess) -> bool {
    if access.is_public() {
        return true;
    }
    match acl.cluster_domain.as_deref() {
        Some(cluster) => access.domain == cluster,
        None => true,
    }
}

/// Require write (DML) access to a table. Missing tables stay `42P01`;
/// visible read-only tables answer `42501`.
/// Whether the open block created `table` and the connection may use it as its
/// own before the metadata commit publishes it.
fn pending_table_visible(session: &SessionContext, schema: &str, table: &str) -> bool {
    let Some(acl) = pg_acl(session) else {
        return false;
    };
    let block = acl.transaction.lock();
    block
        .as_ref()
        .is_some_and(|state| state.pending_acl.can_access(schema, table))
}

/// Whether the open block created this schema and it is not hidden again.
fn pending_schema_visible(session: &SessionContext, schema: &str) -> bool {
    let Some(acl) = pg_acl(session) else {
        return false;
    };
    let block = acl.transaction.lock();
    block
        .as_ref()
        .is_some_and(|state| matches!(state.catalog.schema(schema), Some(Some(_))))
}

pub(crate) async fn require_table_write(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
) -> PgWireResult<()> {
    if pending_table_visible(session, schema, table) {
        return Ok(());
    }
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    let view = acl.view();
    let access = match view.effective_table_access_in_schema(namespace, schema, table) {
        Some(access) if access.privilege.can_read() => access,
        _ => {
            // A table created by another engine (or a public table created
            // after the last refresh) may not be in the cached view yet.
            let Some(mut live) = acl
                .entry()
                .live_table_access_in_schema(namespace, schema, table)
                .await
                .map_err(refresh_error)?
            else {
                return Err(invisible(table));
            };
            live.privilege = view.namespace_privilege(namespace).min(live.privilege);
            live
        }
    };
    if !access.privilege.can_read() {
        return Err(invisible(table));
    }
    if access.privilege.can_write() && write_domain_allows(&acl, &access) {
        Ok(())
    } else {
        Err(insufficient(table))
    }
}

/// Resolve the effective access for a DML check, including a live lookup for
/// a table another engine created after the last view refresh.
async fn resolve_access(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
) -> PgWireResult<Option<TableAccess>> {
    let Some(acl) = pg_acl(session) else {
        return Ok(None);
    };
    let view = acl.view();
    if let Some(access) = view.effective_table_access_in_schema(namespace, schema, table)
        && access.is_visible()
    {
        return Ok(Some(access));
    }
    let Some(mut live) = acl
        .entry()
        .live_table_access_in_schema(namespace, schema, table)
        .await
        .map_err(refresh_error)?
    else {
        return Ok(None);
    };
    let cap = view.namespace_privilege(namespace);
    live.privilege = cap.min(live.privilege);
    if !cap.can_write() {
        live.columns.retain_select();
    }
    Ok(Some(live))
}

/// Require INSERT on every target column. A table-level `rw` covers all
/// columns; otherwise the user's column grants decide.
pub(crate) async fn require_table_insert(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
    columns: &[String],
) -> PgWireResult<()> {
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    let Some(access) = resolve_access(session, namespace, schema, table).await? else {
        return Err(invisible(table));
    };
    if !write_domain_allows(&acl, &access) {
        return Err(insufficient(table));
    }
    if access.privilege.can_write() {
        return Ok(());
    }
    for column in columns {
        if !access.column_allowed(column, ColumnPrivilegeKind::Insert) {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied for table {table} (column \"{column}\")"),
            ));
        }
    }
    Ok(())
}

/// Require UPDATE on every assigned column and SELECT on every column the
/// statement reads. A table-level `rw` covers both.
pub(crate) async fn require_table_update(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
    assigned: &[String],
    read: &[String],
) -> PgWireResult<()> {
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    let Some(access) = resolve_access(session, namespace, schema, table).await? else {
        return Err(invisible(table));
    };
    if !write_domain_allows(&acl, &access) {
        return Err(insufficient(table));
    }
    if access.privilege.can_write() {
        return Ok(());
    }
    for column in assigned {
        if !access.column_allowed(column, ColumnPrivilegeKind::Update) {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied for table {table} (column \"{column}\")"),
            ));
        }
    }
    for column in read {
        if !access.column_allowed(column, ColumnPrivilegeKind::Select) {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied for table {table} (column \"{column}\")"),
            ));
        }
    }
    Ok(())
}

/// Require table-level DELETE and SELECT on the columns the WHERE/RETURNING
/// clauses read. Return the effective access so the caller can choose an
/// execution path that enforces row policies.
/// `None` means RBAC is not enabled.
pub(crate) async fn require_table_delete(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
    read: &[String],
) -> PgWireResult<Option<TableAccess>> {
    let Some(acl) = pg_acl(session) else {
        return Ok(None);
    };
    let Some(access) = resolve_access(session, namespace, schema, table).await? else {
        return Err(invisible(table));
    };
    if !write_domain_allows(&acl, &access) || !access.privilege.can_write() {
        return Err(insufficient(table));
    }
    for column in read {
        if !access.column_allowed(column, ColumnPrivilegeKind::Select) {
            return Err(user_error(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied for table {table} (column \"{column}\")"),
            ));
        }
    }
    Ok(Some(access))
}

/// Require that the user may create a table in `namespace`.
pub(crate) fn require_namespace_write(
    session: &SessionContext,
    namespace: &str,
) -> PgWireResult<()> {
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    let view = acl.view();
    let Some(access) = view.namespace_access(namespace) else {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            "3D000".to_string(),
            format!("database \"{namespace}\" does not exist"),
        ))));
    };
    let same_write_domain = access.is_public()
        || acl
            .cluster_domain
            .as_deref()
            .is_none_or(|cluster| access.domain == cluster);
    if !access.privilege.can_read() {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            "3D000".to_string(),
            format!("database \"{namespace}\" does not exist"),
        ))));
    }
    if access.privilege.can_write() && same_write_domain {
        Ok(())
    } else {
        Err(insufficient(namespace))
    }
}

/// Require `CREATEDB`, superuser, or domain administration for
/// `CREATE DATABASE`.
///
/// A LakeSoul namespace is a PostgreSQL database, so `CREATE DATABASE` is a
/// cluster-level operation: there is no existing namespace ACL to consult.
/// The stock behaviour is preserved without `--rbac`.
pub(crate) fn require_create_database(
    session: &SessionContext,
    domain: Option<&str>,
) -> PgWireResult<()> {
    let Some(policy) = crate::policy_rules::policy_session(session) else {
        return Ok(());
    };
    let roles = policy.roles();
    let allowed = roles
        .role_by_name(&policy.current_user())
        .is_some_and(|role| role.superuser || role.create_db)
        || domain.is_some_and(|domain| policy.view().is_domain_admin(domain));
    if allowed {
        Ok(())
    } else {
        Err(user_error(
            INSUFFICIENT_PRIVILEGE,
            "permission denied to create database".to_string(),
        ))
    }
}

fn schema_write_domain_allows(acl: &PgAclSession, access: &SchemaAccess) -> bool {
    if access.is_public() {
        return true;
    }
    match acl.cluster_domain.as_deref() {
        Some(cluster) => access.domain == cluster,
        None => true,
    }
}

/// A schema's effective access while a block has staged owner/rename/create
/// changes. `None` means the block has no opinion and the published ACL view
/// is authoritative; `Some(None)` means the block made the schema disappear.
fn pending_schema_access(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
) -> Option<Option<SchemaAccess>> {
    let schemas = crate::schema_catalog::schema_catalog(session)?;
    if !schemas.is_pending(schema) {
        return None;
    }
    let acl = pg_acl(session)?;
    let view = acl.view();
    let namespace_access = view.namespace_access(namespace)?;
    let Some(entry) = schemas.pending_entry(schema) else {
        return Some(None);
    };
    let user = crate::policy_rules::policy_session(session)
        .map(|policy| policy.current_user())
        .unwrap_or_default();
    let same_domain = entry.is_public()
        || acl
            .cluster_domain
            .as_deref()
            .is_none_or(|cluster| entry.domain == cluster);
    let owner = same_domain && !entry.creator.is_empty() && entry.creator == user;
    let admin = view.is_domain_admin(&entry.domain);
    // Published explicit grants survive a staged owner/comment change; a
    // schema created inside the block has none yet (legacy rules).
    let published = view.schema_access(namespace, schema);
    let explicit = published.as_ref().is_some_and(|access| access.explicit);
    let usage_granted = published
        .as_ref()
        .is_some_and(|access| access.usage_granted);
    let create_granted = published
        .as_ref()
        .is_some_and(|access| access.create_granted);
    let usage_grant_option = published
        .as_ref()
        .is_some_and(|access| access.usage_grant_option);
    let create_grant_option = published
        .as_ref()
        .is_some_and(|access| access.create_grant_option);
    let schema_grants = published
        .as_ref()
        .map(|access| access.schema_grants.clone())
        .unwrap_or_default();
    let privileged = owner || admin;
    let can_use = if explicit && !privileged && !entry.is_public() {
        namespace_access.privilege.can_read() && usage_granted
    } else {
        namespace_access.privilege.can_read()
    };
    let can_create = if entry.is_public() {
        namespace_access.privilege.can_write()
    } else if explicit {
        same_domain
            && (privileged || (create_granted && namespace_access.privilege.can_write()))
    } else {
        same_domain && privileged
    };
    Some(Some(SchemaAccess {
        namespace: namespace.to_string(),
        schema: schema.to_string(),
        domain: entry.domain,
        creator: entry.creator,
        owner,
        admin,
        can_use,
        can_create,
        explicit,
        usage_granted,
        create_granted,
        usage_grant_option,
        create_grant_option,
        schema_grants,
    }))
}

/// Require that the user may create objects in a PostgreSQL schema.
///
/// `public` keeps the namespace-write rule. A custom schema is created by its
/// owner; a schema missing from the ACL view (created by a peer since the last
/// refresh) falls back to namespace write, the same gate CREATE SCHEMA used.
pub(crate) fn require_schema_create(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
) -> PgWireResult<()> {
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    if schema.eq_ignore_ascii_case(lakesoul_metadata::PUBLIC_PG_SCHEMA) {
        return require_namespace_write(session, namespace);
    }
    if let Some(pending) = pending_schema_access(session, namespace, schema) {
        let Some(access) = pending else {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                "3F000".to_string(),
                format!("schema \"{schema}\" does not exist"),
            ))));
        };
        return if access.can_create && schema_write_domain_allows(&acl, &access) {
            Ok(())
        } else {
            Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                INSUFFICIENT_PRIVILEGE.to_string(),
                format!("permission denied for schema {schema}"),
            ))))
        };
    }
    // Resolve existence first: a missing schema is 3F000, while an existing
    // schema the ACL view has not refreshed yet is a permission decision.
    crate::ddl::schema_for(session, namespace, schema)?;
    let view = acl.view();
    let Some(access) = view.schema_access(namespace, schema) else {
        if pending_schema_visible(session, schema) {
            return Ok(());
        }
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            INSUFFICIENT_PRIVILEGE.to_string(),
            format!("permission denied for schema {schema}"),
        ))));
    };
    if !access.can_use {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            "3F000".to_string(),
            format!("schema \"{schema}\" does not exist"),
        ))));
    }
    if access.can_create && schema_write_domain_allows(&acl, &access) {
        Ok(())
    } else {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            INSUFFICIENT_PRIVILEGE.to_string(),
            format!("permission denied for schema {schema}"),
        ))))
    }
}

/// Require schema ownership/admin rights for schema DDL.
pub(crate) fn require_schema_ddl(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
) -> PgWireResult<()> {
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    if schema.eq_ignore_ascii_case(lakesoul_metadata::PUBLIC_PG_SCHEMA) {
        return Err(user_error(
            "0A000",
            "cannot drop the public schema".to_string(),
        ));
    }
    if let Some(pending) = pending_schema_access(session, namespace, schema) {
        let Some(access) = pending else {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                "3F000".to_string(),
                format!("schema \"{schema}\" does not exist"),
            ))));
        };
        return if access.can_ddl() && schema_write_domain_allows(&acl, &access) {
            Ok(())
        } else {
            Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_string(),
                INSUFFICIENT_PRIVILEGE.to_string(),
                format!("permission denied for schema {schema}"),
            ))))
        };
    }
    let view = acl.view();
    let Some(access) = view.schema_access(namespace, schema) else {
        // A schema created in this block is not in the published ACL view yet.
        // Anything else must wait for the ACL refresh; namespace write alone
        // does not make another owner's schema droppable.
        if pending_schema_visible(session, schema) {
            return Ok(());
        }
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            INSUFFICIENT_PRIVILEGE.to_string(),
            format!("permission denied for schema {schema}"),
        ))));
    };
    if !access.can_use {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            "3F000".to_string(),
            format!("schema \"{schema}\" does not exist"),
        ))));
    }
    if access.can_ddl() && schema_write_domain_allows(&acl, &access) {
        Ok(())
    } else {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            INSUFFICIENT_PRIVILEGE.to_string(),
            format!("permission denied for schema {schema}"),
        ))))
    }
}

/// Require ownership/admin rights for DDL.
pub(crate) fn require_table_ddl(
    session: &SessionContext,
    namespace: &str,
    schema: &str,
    table: &str,
) -> PgWireResult<()> {
    if pending_table_visible(session, schema, table) {
        return Ok(());
    }
    let Some(acl) = pg_acl(session) else {
        return Ok(());
    };
    let view = acl.view();
    let Some(access) = view.effective_table_access_in_schema(namespace, schema, table)
    else {
        return Err(invisible(table));
    };
    if !access.privilege.can_read() {
        return Err(invisible(table));
    }
    if access.can_ddl() && write_domain_allows(&acl, &access) {
        Ok(())
    } else {
        Err(insufficient(table))
    }
}

pub(crate) fn refresh_error(
    error: lakesoul_metadata::LakeSoulMetaDataError,
) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "XX000".to_string(),
        format!("refreshing table ACLs failed: {error}"),
    )))
}

async fn refresh_for(client: &(impl ClientInfo + ?Sized)) -> PgWireResult<()> {
    let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
        return Ok(());
    };
    // Each statement starts with a clean policy command/target context and a
    // fresh set of scans; DataFusion may optimize one statement twice, and the
    // rule must not double-filter.
    if let Some(policy) = session.session.policy() {
        policy.begin_statement();
    }
    let Some(acl) = session.session.acl() else {
        return Ok(());
    };
    if acl.refresh_if_stale().await.map_err(refresh_error)? {
        session
            .session
            .replace_visible_databases(acl.view().visible_namespaces());
        // A plan prepared under the old visibility must not keep reading a
        // table after a revoke (or keep missing one after a grant).
        session.settings.bump();
    }
    session.session.reload_views_if_acl_changed().await;
    Ok(())
}

/// Refreshes the connection ACL view before every statement.
pub(crate) struct AclRefreshHook;

impl QueryHook for AclRefreshHook {
    fn handle_simple_query<'a>(
        &'a self,
        _statement: &'a datafusion::sql::sqlparser::ast::Statement,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            match refresh_for(client).await {
                Ok(()) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        _statement: &'a datafusion::sql::sqlparser::ast::Statement,
        _session_context: &'a SessionContext,
        client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<
        'a,
        Option<PgWireResult<datafusion::logical_expr::LogicalPlan>>,
    > {
        Box::pin(async move {
            match refresh_for(client).await {
                Ok(()) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        _statement: &'a datafusion::sql::sqlparser::ast::Statement,
        _logical_plan: &'a datafusion::logical_expr::LogicalPlan,
        _params: &'a datafusion::common::ParamValues,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            match refresh_for(client).await {
                Ok(()) => None,
                Err(error) => Some(Err(error)),
            }
        })
    }
}
