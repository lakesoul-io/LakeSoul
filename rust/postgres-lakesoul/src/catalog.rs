// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Connection-local PG catalog layer.
//!
//! PostgreSQL maps a database to exactly one LakeSoul namespace. A
//! connection therefore sees:
//!
//! - a real [`PgLakeSoulCatalog`] for the current database, exposing the
//!   `public` schema (backed by the mapped LakeSoul namespace) and the
//!   `pg_catalog` virtual schema;
//! - an empty marker catalog for every *other* visible namespace, so that
//!   `pg_catalog.pg_database` lists them while `pg_namespace`/`pg_class`
//!   stay scoped to the current database, matching PostgreSQL's
//!   no-cross-database-query semantics.
//!
//! The namespace list is snapshotted once during connection startup from the
//! async metadata client; [`CatalogProviderList::catalog_names`] is a sync
//! interface, so it reads that snapshot instead of blocking on metadata.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result};
use lakesoul_datafusion::catalog::{
    CatalogSnapshot, LakeSoulNamespace, LakeSoulProviderOptions,
};
use lakesoul_datafusion::datasource::table_provider::{
    LakeSoulTableProvider, TableReadSnapshot,
};
use lakesoul_metadata::MetaDataClientRef;
use parking_lot::RwLock;

use crate::acl::PgAclSession;
use crate::auth::DomainAccess;
use crate::federation::FederationRuntime;
use crate::pg_settings::{PgParameters, TIME_TRAVEL_PARAMETER};

/// The single user-visible schema of a PG database: `public` maps to the
/// LakeSoul namespace named by the database connection parameter.
pub const PUBLIC_SCHEMA: &str = "public";

/// Empty schema used as the rewrite target for an unqualified relation that no
/// schema of the active `search_path` holds. Resolving it as a real, empty
/// schema turns the miss into PostgreSQL's `42P01` instead of a catalog miss
/// or a fallback to `public`.
pub const SEARCH_PATH_MISS_SCHEMA: &str = "lakesoul_search_path_miss";

/// The real catalog backing one PG database.
///
/// Schemas are fixed: `public` (the mapped LakeSoul namespace) plus whatever
/// the `pg_catalog` setup registers as a virtual schema. LakeSoul namespaces
/// other than the mapped one are intentionally invisible here — they are
/// separate PG databases, not schemas.
#[derive(Debug)]
pub struct PgLakeSoulCatalog {
    public_schema: Arc<PgPublicSchema>,
    temp_schema: Arc<crate::temp_table::PgTempSchema>,
    /// PG-only custom schemas; `public` stays in `public_schema`.
    custom_schemas: RwLock<BTreeMap<String, Arc<PgPublicSchema>>>,
    factory: Arc<PgSchemaFactory>,
    virtual_schemas: RwLock<BTreeMap<String, Arc<dyn SchemaProvider>>>,
}

/// Everything a new custom-schema provider needs. The schemas are created at
/// session start from `table_info` and registered dynamically by
/// `CREATE SCHEMA` / the first table created in a schema.
#[derive(Clone)]
pub struct PgSchemaFactory {
    client: MetaDataClientRef,
    provider_options: LakeSoulProviderOptions,
    namespace: String,
    user: String,
    access: Option<DomainAccess>,
    acl: Option<Arc<PgAclSession>>,
    parameters: Arc<PgParameters>,
    transaction: crate::transaction::SharedTransaction,
    view_catalog: Arc<crate::view_catalog::ViewCatalog>,
    snapshot: Arc<CatalogSnapshot>,
}

impl std::fmt::Debug for PgSchemaFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgSchemaFactory{...}").finish()
    }
}

impl PgSchemaFactory {
    pub fn build(
        &self,
        schema: &str,
        tables: impl IntoIterator<Item = String>,
        domains: impl IntoIterator<Item = (String, String)>,
    ) -> Arc<PgPublicSchema> {
        let local = Arc::new(LakeSoulNamespace::with_pg_schema(
            Arc::clone(&self.client),
            self.provider_options.clone(),
            &self.namespace,
            schema,
            Arc::clone(&self.snapshot),
            tables,
            domains,
        ));
        Arc::new(PgPublicSchema::new(
            schema,
            local,
            None,
            &self.namespace,
            &self.user,
            self.access.clone(),
            self.acl.clone(),
            Arc::clone(&self.parameters),
            self.transaction.clone(),
            Arc::clone(&self.view_catalog),
        ))
    }
}

/// One non-public schema loaded from metadata at connection start.
#[derive(Debug, Clone, Default)]
pub struct PgSchemaSeed {
    pub name: String,
    pub tables: Vec<String>,
    pub domains: Vec<(String, String)>,
}

impl PgLakeSoulCatalog {
    pub fn new(
        public_schema: Arc<PgPublicSchema>,
        factory: Arc<PgSchemaFactory>,
        custom_schemas: Vec<(String, Arc<PgPublicSchema>)>,
        temp_schema: Arc<crate::temp_table::PgTempSchema>,
    ) -> Self {
        let mut virtual_schemas: BTreeMap<String, Arc<dyn SchemaProvider>> =
            BTreeMap::new();
        virtual_schemas.insert(
            crate::temp_table::TEMP_SCHEMA.to_string(),
            Arc::clone(&temp_schema) as Arc<dyn SchemaProvider>,
        );
        virtual_schemas.insert(
            SEARCH_PATH_MISS_SCHEMA.to_string(),
            Arc::new(SearchPathMissSchema) as Arc<dyn SchemaProvider>,
        );
        Self {
            public_schema,
            temp_schema,
            custom_schemas: RwLock::new(custom_schemas.into_iter().collect()),
            factory,
            virtual_schemas: RwLock::new(virtual_schemas),
        }
    }

    /// Build a provider for a schema without publishing it in the catalog.
    ///
    /// A `CREATE SCHEMA` inside a block stages this provider in the
    /// transaction overlay; only the commit makes the schema real.
    pub fn build_pg_schema(&self, name: &str) -> Arc<PgPublicSchema> {
        self.factory.build(name, [], [])
    }

    /// Register an empty custom schema, creating its provider on first use.
    pub fn register_pg_schema(&self, name: &str) -> Arc<PgPublicSchema> {
        let mut schemas = self.custom_schemas.write();
        Arc::clone(
            schemas
                .entry(name.to_string())
                .or_insert_with(|| self.build_pg_schema(name)),
        )
    }

    pub fn deregister_pg_schema(&self, name: &str) -> Option<Arc<PgPublicSchema>> {
        self.custom_schemas.write().remove(name)
    }

    /// Reconcile the published custom-schema providers with the snapshot's
    /// schema names after a transaction block commits schema DDL.
    pub fn sync_pg_schemas(&self, names: &[String]) {
        let mut schemas = self.custom_schemas.write();
        schemas.retain(|name, _| names.iter().any(|candidate| candidate == name));
        for name in names {
            if name != PUBLIC_SCHEMA {
                schemas
                    .entry(name.clone())
                    .or_insert_with(|| self.build_pg_schema(name));
            }
        }
    }
}

/// `public` schema of one PostgreSQL database: LakeSoul tables plus foreign
/// tables defined for that database.
///
/// Under domain enforcement (`access` is set) a LakeSoul table outside the
/// connection's domain does not exist for it: [`SchemaProvider::table`]
/// checks the domain of the table it just read from metadata, and the
/// synchronous methods consult the domains the catalog snapshot holds. A
/// table the snapshot does not know yet (created by another process since
/// the last refresh) is therefore listed, `table_exist`-ed and dropped only
/// after the next refresh, while queries resolve it at once. Foreign tables
/// keep their own per-user rules.
pub struct PgPublicSchema {
    /// PostgreSQL schema this provider resolves. `public` keeps the shared
    /// namespace snapshot; a custom schema is PG-only.
    schema: String,
    local: Arc<LakeSoulNamespace>,
    federation: Option<Arc<FederationRuntime>>,
    database: String,
    user: String,
    access: Option<DomainAccess>,
    acl: Option<Arc<PgAclSession>>,
    /// Connection-local session parameters; `lakesoul.read.time_travel` pins
    /// every local table scan resolved through this schema.
    parameters: Arc<PgParameters>,
    /// Pending DDL of the connection's open transaction block.
    transaction: crate::transaction::SharedTransaction,
    /// Persistent PostgreSQL views stored in `pg.views`.
    view_catalog: Arc<crate::view_catalog::ViewCatalog>,
}

impl std::fmt::Debug for PgPublicSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgPublicSchema")
            .field("database", &self.database)
            .field("user", &self.user)
            .field("federation", &self.federation.is_some())
            .field("access", &self.access)
            .field("acl", &self.acl.is_some())
            .finish()
    }
}

impl PgPublicSchema {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        schema: &str,
        local: Arc<LakeSoulNamespace>,
        federation: Option<Arc<FederationRuntime>>,
        database: &str,
        user: &str,
        access: Option<DomainAccess>,
        acl: Option<Arc<PgAclSession>>,
        parameters: Arc<PgParameters>,
        transaction: crate::transaction::SharedTransaction,
        view_catalog: Arc<crate::view_catalog::ViewCatalog>,
    ) -> Self {
        Self {
            schema: schema.to_string(),
            local,
            federation,
            database: database.to_string(),
            user: user.to_string(),
            access,
            acl,
            parameters,
            transaction,
            view_catalog,
        }
    }

    /// Reload this custom schema's locally-created table listing from
    /// metadata (after another session or a move changed its contents).
    pub(crate) async fn refresh_pg_schema(&self) -> Result<()> {
        self.local.refresh_pg_schema().await.map_err(|error| {
            DataFusionError::Execution(format!("reloading schema tables failed: {error}"))
        })
    }

    /// Pin a local table to the session's `lakesoul.read.time_travel`.
    ///
    /// Foreign tables are not LakeSoul providers and keep reading their
    /// current state. An invalid value can only come from `set_config` (SET
    /// validates it); leave the table at latest rather than failing the whole
    /// resolution, and let the scan report the bad parameter if it matters.
    fn pin_session_read(&self, table: Arc<dyn TableProvider>) -> Arc<dyn TableProvider> {
        let Some(raw) = self.parameters.get(TIME_TRAVEL_PARAMETER) else {
            return table;
        };
        let raw = raw.trim();
        if raw.is_empty() {
            return table;
        }
        let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(raw) else {
            return table;
        };
        let provider: &dyn Any = table.as_ref();
        let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
            return table;
        };
        Arc::new(
            provider.snapshot_view_requiring_data(TableReadSnapshot::AsOfMs(
                parsed.timestamp_millis(),
            )),
        )
    }

    /// A pending-catalog key that keeps `public.foo` and `marts.foo` apart.
    fn pending_key(&self, name: &str) -> String {
        crate::ddl_transaction::pending_key(&self.schema, name)
    }

    /// The block's pending provider or hidden marker for `name`, if any.
    fn pending(&self, name: &str) -> Option<Option<Arc<dyn TableProvider>>> {
        let transaction = self.transaction.lock();
        let state = transaction.as_ref()?;
        let key = self.pending_key(name);
        if let Some(table) = state.catalog.table(&key) {
            return Some(Some(table));
        }
        state.catalog.is_hidden(&key).then_some(None)
    }

    /// The block's pending view or hidden marker for `name`, if any.
    fn pending_view(&self, name: &str) -> Option<Option<Arc<dyn TableProvider>>> {
        let transaction = self.transaction.lock();
        let state = transaction.as_ref()?;
        let key = self.pending_key(name);
        if let Some(view) = state.catalog.view(&key) {
            return Some(Some(view));
        }
        state.catalog.is_view_hidden(&key).then_some(None)
    }

    #[cfg(test)]
    pub fn snapshot(&self) -> &Arc<CatalogSnapshot> {
        self.local.snapshot()
    }

    /// Whether the snapshot places `table` in a domain this connection may
    /// see. Always true without domain enforcement; false for a table the
    /// snapshot does not know.
    fn visible_in_snapshot(&self, table: &str) -> bool {
        if let Some(acl) = &self.acl {
            return acl.view().table_is_visible_in_schema(
                self.local.namespace(),
                &self.schema,
                table,
            );
        }
        let Some(access) = &self.access else {
            return true;
        };
        self.local
            .table_domain(table)
            .is_some_and(|domain| access.allows(&domain))
    }

    /// Whether a table read from metadata is visible to this connection.
    fn visible_provider(&self, table: &Arc<dyn TableProvider>) -> bool {
        if let Some(acl) = &self.acl {
            return table.downcast_ref::<LakeSoulTableProvider>().is_some_and(
                |provider| {
                    let info = provider.table_info();
                    acl.view().table_is_visible_in_schema(
                        &info.table_namespace,
                        lakesoul_metadata::pg_schema_of(&info),
                        &info.table_name,
                    )
                },
            );
        }
        let Some(access) = &self.access else {
            return true;
        };
        // Fail closed: the local namespace only builds LakeSoul tables, so
        // anything else has no domain to check.
        table
            .downcast_ref::<LakeSoulTableProvider>()
            .is_some_and(|provider| access.allows(&provider.table_info().domain))
    }
}

#[async_trait]
impl SchemaProvider for PgPublicSchema {
    fn table_names(&self) -> Vec<String> {
        let mut names = self.local.table_names();
        if self.access.is_some() || self.acl.is_some() {
            names.retain(|name| self.visible_in_snapshot(name));
        }
        if let Some(federation) = &self.federation {
            let acl = self.acl.as_ref().map(|acl| acl.view());
            for name in federation.visible_foreign_names(
                &self.database,
                &self.user,
                self.access.as_ref().map(DomainAccess::domain),
                acl.as_deref(),
            ) {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        names.extend(self.view_catalog.names(&self.schema));
        let transaction = self.transaction.lock();
        let mut names = match transaction.as_ref() {
            Some(state) => {
                let mut names = state.catalog.table_names(&self.schema, names);
                names.extend(state.catalog.view_names(&self.schema));
                let prefix = if self.schema == PUBLIC_SCHEMA {
                    String::new()
                } else {
                    format!("{}.", self.schema)
                };
                names.retain(|name| {
                    !state.catalog.is_view_hidden(&format!("{prefix}{name}"))
                });
                names
            }
            None => names,
        };
        names.sort();
        names.dedup();
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(pending) = self.pending(name) {
            return Ok(pending);
        }
        if let Some(pending) = self.pending_view(name) {
            return Ok(pending);
        }
        if let Some(view) = self.view_catalog.table(&self.schema, name) {
            return Ok(Some(view));
        }
        if self.schema == PUBLIC_SCHEMA
            && let Some(acl) = &self.acl
            && !acl.view().table_is_visible_in_schema(
                self.local.namespace(),
                &self.schema,
                name,
            )
        {
            // A table created by another engine after this session's last ACL
            // refresh is not in the view yet. Resolve that one table live
            // before reporting it missing; no full metadata scan is needed.
            let live = acl
                .live_table_access_in_schema(self.local.namespace(), &self.schema, name)
                .await
                .map_err(|error| {
                    datafusion::error::DataFusionError::External(Box::new(error))
                })?;
            if let Some(live) = live
                && live.privilege.can_read()
            {
                let table = self.local.table(name).await?;
                return Ok(table.map(|table| self.pin_session_read(table)));
            }
        }
        if self.schema == PUBLIC_SCHEMA
            && let Some(federation) = &self.federation
            && federation.is_foreign(&self.database, name)
        {
            if let Some(acl) = &self.acl
                && !federation
                    .foreign_table_privilege(
                        &self.database,
                        name,
                        &self.user,
                        self.access.as_ref().map(DomainAccess::domain),
                        Some(&acl.view()),
                    )
                    .can_read()
            {
                return Ok(None);
            }
            let acl_view = self.acl.as_ref().map(|acl| acl.view());
            if let Some(table) = federation
                .provider(
                    &self.database,
                    &self.user,
                    name,
                    self.access.as_ref().map(DomainAccess::domain),
                    acl_view.as_deref(),
                )
                .await
                .map_err(|error| DataFusionError::External(error.into()))?
            {
                // Direct-read foreign tables bypass the planner and the S3
                // proxy. A path that belongs to a restricted LakeSoul table
                // must not be reachable through them, even if the foreign
                // table predates the restriction.
                let direct_read_path = table
                    .downcast_ref::<
                        lakesoul_datafusion::federation::external_file::ExternalFileTableProvider,
                    >()
                    .map(|external| external.path())
                    .or_else(|| {
                        table
                            .downcast_ref::<
                                lakesoul_datafusion::federation::iceberg::IcebergFdwTableProvider,
                            >()
                            .and_then(|iceberg| iceberg.path())
                    });
                if let Some(path) = direct_read_path
                    && let (Some(acl), Some(domain)) =
                        (&self.acl, self.access.as_ref().map(DomainAccess::domain))
                {
                    let restricted = acl
                        .direct_access_restricted_by_path(path, domain)
                        .await
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    if restricted == Some(true) {
                        return Ok(None);
                    }
                }
                return Ok(Some(table));
            }
        }
        let table = self.local.table(name).await?;
        if let Some(table) = table
            .filter(|table| self.visible_provider(table))
            .map(|table| self.pin_session_read(table))
        {
            return Ok(Some(table));
        }
        self.view_catalog.ensure_loaded(&self.schema, name).await
    }

    fn table_exist(&self, name: &str) -> bool {
        if let Some(pending) = self.pending(name) {
            return pending.is_some();
        }
        if let Some(pending) = self.pending_view(name) {
            return pending.is_some();
        }
        if self.view_catalog.exists(&self.schema, name) {
            return true;
        }
        if self.schema == PUBLIC_SCHEMA
            && let Some(federation) = &self.federation
            && federation.is_foreign(&self.database, name)
        {
            return self.acl.as_ref().is_none_or(|acl| {
                federation
                    .foreign_table_privilege(
                        &self.database,
                        name,
                        &self.user,
                        self.access.as_ref().map(DomainAccess::domain),
                        Some(&acl.view()),
                    )
                    .can_read()
            });
        }
        self.local.table_exist(name) && self.visible_in_snapshot(name)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.local.register_table(name, table)
    }

    /// Authorize the exact row being deleted. Cached listings may lag behind
    /// another coordinator's CREATE or same-name replacement, so they cannot
    /// decide either permission or existence for a destructive operation.
    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(acl) = self.acl.clone() {
            let view = acl.view();
            if !view.table_is_visible_in_schema(
                self.local.namespace(),
                &self.schema,
                name,
            ) {
                return Ok(None);
            }
            return self.local.deregister_table_if(name, move |table_info| {
                view.table_access_in_schema(
                    &table_info.table_namespace,
                    lakesoul_metadata::pg_schema_of(table_info),
                    &table_info.table_name,
                )
                .is_some_and(|access| {
                    access.table_id == table_info.table_id && access.can_ddl()
                })
            });
        }
        let Some(access) = self.access.clone() else {
            return self.local.deregister_table(name);
        };
        self.local.deregister_table_if(name, move |table_info| {
            access.allows(&table_info.domain)
        })
    }
}

impl CatalogProvider for PgLakeSoulCatalog {
    fn schema_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .virtual_schemas
            .read()
            .keys()
            .filter(|name| {
                (*name != crate::temp_table::TEMP_SCHEMA || self.temp_schema.has_tables())
                    && *name != SEARCH_PATH_MISS_SCHEMA
            })
            .cloned()
            .collect();
        names.push(PUBLIC_SCHEMA.to_string());
        names.extend(self.custom_schemas.read().keys().cloned());
        // A schema registered after this connection started becomes visible
        // through the shared snapshot; `schema()` lazily materializes it.
        for schema in self.factory.snapshot.schemas(&self.factory.namespace) {
            if !names.contains(&schema) {
                names.push(schema);
            }
        }
        if let Some(state) = self.factory.transaction.lock().as_ref() {
            names = state.catalog.schema_names(names);
        }
        names.sort();
        names.dedup();
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if name == PUBLIC_SCHEMA {
            return Some(Arc::clone(&self.public_schema) as Arc<dyn SchemaProvider>);
        }
        let pending = self
            .factory
            .transaction
            .lock()
            .as_ref()
            .and_then(|state| state.catalog.schema(name));
        if let Some(pending) = pending {
            return pending;
        }
        if let Some(schema) = self.custom_schemas.read().get(name) {
            return Some(Arc::clone(schema) as Arc<dyn SchemaProvider>);
        }
        if self
            .factory
            .snapshot
            .has_schema(&self.factory.namespace, name)
        {
            return Some(self.register_pg_schema(name) as Arc<dyn SchemaProvider>);
        }
        self.virtual_schemas
            .read()
            .get(name)
            .map(|schema| Arc::clone(schema) as Arc<dyn SchemaProvider>)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        if name == "pg_catalog" {
            Ok(self.virtual_schemas.write().insert(name.into(), schema))
        } else {
            Err(DataFusionError::NotImplemented(format!(
                "cannot create schema {name:?} in a read-only LakeSoul session"
            )))
        }
    }

    fn deregister_schema(
        &self,
        _name: &str,
        _cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Err(DataFusionError::NotImplemented(
            "cannot drop schemas in a read-only LakeSoul session".to_string(),
        ))
    }
}

/// Reload the per-schema table listings of already-registered custom schema
/// providers after a relation moved between schemas.
pub(crate) async fn refresh_pg_schema_tables(
    context: &datafusion::prelude::SessionContext,
    database: &str,
    schemas: &[&str],
) {
    let Some(catalog) = context.state().catalog_list().catalog(database) else {
        return;
    };
    let Some(catalog) = catalog.as_ref().downcast_ref::<PgLakeSoulCatalog>() else {
        return;
    };
    for schema in schemas {
        if *schema == PUBLIC_SCHEMA {
            continue;
        }
        let provider = catalog.custom_schemas.read().get(*schema).cloned();
        if let Some(provider) = provider
            && let Err(error) = provider.refresh_pg_schema().await
        {
            tracing::warn!(%error, schema = %schema, "reloading custom schema tables failed");
        }
    }
}

/// Refresh the shared snapshot and reconcile this connection's published
/// custom-schema providers after schema DDL.
pub(crate) async fn refresh_pg_schemas(
    context: &datafusion::prelude::SessionContext,
    database: &str,
    snapshot: &Arc<CatalogSnapshot>,
) -> Result<()> {
    snapshot.refresh().await.map_err(|error| {
        DataFusionError::Execution(format!(
            "refreshing the catalog snapshot failed: {error}"
        ))
    })?;
    let names = snapshot.schemas(database);
    if let Some(catalog) = context.state().catalog_list().catalog(database)
        && let Some(catalog) = catalog.as_ref().downcast_ref::<PgLakeSoulCatalog>()
    {
        catalog.sync_pg_schemas(&names);
    }
    Ok(())
}

/// The empty schema [`SEARCH_PATH_MISS_SCHEMA`] resolves to.
#[derive(Debug)]
struct SearchPathMissSchema;

#[async_trait::async_trait]
impl SchemaProvider for SearchPathMissSchema {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(&self, _name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(None)
    }

    fn table_exist(&self, _name: &str) -> bool {
        false
    }
}

/// Placeholder for a LakeSoul namespace that is visible in `pg_database` but
/// is not this connection's database.
#[derive(Debug)]
struct EmptyDatabaseCatalog;

impl CatalogProvider for EmptyDatabaseCatalog {
    fn schema_names(&self) -> Vec<String> {
        vec![]
    }

    fn schema(&self, _name: &str) -> Option<Arc<dyn SchemaProvider>> {
        None
    }

    fn register_schema(
        &self,
        name: &str,
        _schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Err(DataFusionError::NotImplemented(format!(
            "cannot create schema {name:?}: cross-database objects are not supported"
        )))
    }

    fn deregister_schema(
        &self,
        _name: &str,
        _cascade: bool,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        Err(DataFusionError::NotImplemented(
            "cannot drop schemas in a read-only LakeSoul session".to_string(),
        ))
    }
}

/// Catalog list that turns every visible LakeSoul namespace into a PG
/// database entry.
///
/// `pg_catalog.pg_database` traverses `catalog_names()` only, while
/// `pg_namespace` and `pg_class` additionally walk each catalog's schemas
/// and tables. Listing the other namespaces as empty catalogs makes them
/// visible as databases while keeping object visibility scoped to the
/// current database.
///
/// The pinned `datafusion-postgres` fork (branch `pg-catalog-master`) restores
/// `PgCatalogOptions::include_synthetic_postgres_database`, which LakeSoul
/// sets to `false`: no synthetic `postgres` row is appended to
/// `pg_catalog.pg_database`, so listings show exactly the LakeSoul
/// namespaces. (Upstream master since 3ef93e6 always adds the row.)
#[derive(Debug)]
pub struct PgDatabaseCatalogList {
    /// The database selected by this connection at startup.
    current_database: String,
    /// Namespaces visible to this connection (startup snapshot).
    visible_databases: RwLock<BTreeSet<String>>,
    /// Real catalog backing `current_database`.
    current_catalog: RwLock<Option<Arc<dyn CatalogProvider>>>,
    marker_catalog: Arc<dyn CatalogProvider>,
}

impl PgDatabaseCatalogList {
    pub fn new(
        current_database: String,
        visible_databases: BTreeSet<String>,
        current_catalog: Arc<dyn CatalogProvider>,
    ) -> Self {
        Self {
            current_database,
            visible_databases: RwLock::new(visible_databases),
            current_catalog: RwLock::new(Some(current_catalog)),
            marker_catalog: Arc::new(EmptyDatabaseCatalog),
        }
    }

    /// Databases visible in `pg_catalog.pg_database`.
    pub fn database_names(&self) -> Vec<String> {
        self.visible_databases.read().iter().cloned().collect()
    }

    /// Replace the visible database set after an ACL refresh.
    pub fn replace_visible_databases(&self, databases: BTreeSet<String>) {
        *self.visible_databases.write() = databases;
    }

    /// Make a database created by this connection visible in its catalog.
    pub(crate) fn register_database(&self, name: String) {
        self.visible_databases.write().insert(name);
    }
}

impl CatalogProviderList for PgDatabaseCatalogList {
    /// Only the current database may install its real catalog; registering
    /// into a marker database is a no-op.
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        if name == self.current_database {
            self.current_catalog.write().replace(catalog)
        } else {
            None
        }
    }

    fn catalog_names(&self) -> Vec<String> {
        self.database_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        if name == self.current_database {
            self.current_catalog.read().clone()
        } else if self.visible_databases.read().contains(name) {
            Some(Arc::clone(&self.marker_catalog))
        } else {
            None
        }
    }
}

/// Builds the real catalog for the current PG database.
///
/// `snapshot` is the session factory's metadata view: every connection shares
/// it, so one process runs one background refresher rather than one per
/// connection.
#[cfg(test)]
pub fn pg_lakesoul_catalog(
    client: MetaDataClientRef,
    provider_options: LakeSoulProviderOptions,
    namespace: &str,
    snapshot: Arc<CatalogSnapshot>,
) -> Arc<PgLakeSoulCatalog> {
    let temp = Arc::new(
        crate::temp_table::TempTableCatalog::new(
            std::env::temp_dir().join("lakesoul-pg"),
        )
        .expect("temporary table directory"),
    );
    let view_catalog = Arc::new(crate::view_catalog::ViewCatalog::new(
        Arc::clone(&client),
        namespace.to_string(),
    ));
    pg_lakesoul_catalog_with_federation(
        client,
        provider_options,
        namespace,
        snapshot,
        None,
        "",
        None,
        None,
        Arc::new(PgParameters::default()),
        crate::transaction::shared(),
        temp,
        view_catalog,
        Vec::new(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn pg_lakesoul_catalog_with_federation(
    client: MetaDataClientRef,
    provider_options: LakeSoulProviderOptions,
    namespace: &str,
    snapshot: Arc<CatalogSnapshot>,
    federation: Option<Arc<FederationRuntime>>,
    user: &str,
    access: Option<DomainAccess>,
    acl: Option<Arc<PgAclSession>>,
    parameters: Arc<PgParameters>,
    transaction: crate::transaction::SharedTransaction,
    temp_tables: Arc<crate::temp_table::TempTableCatalog>,
    view_catalog: Arc<crate::view_catalog::ViewCatalog>,
    custom_schemas: Vec<PgSchemaSeed>,
) -> Arc<PgLakeSoulCatalog> {
    let factory = Arc::new(PgSchemaFactory {
        client: Arc::clone(&client),
        provider_options: provider_options.clone(),
        namespace: namespace.to_string(),
        user: user.to_string(),
        access: access.clone(),
        acl: acl.clone(),
        parameters: Arc::clone(&parameters),
        transaction: transaction.clone(),
        view_catalog: Arc::clone(&view_catalog),
        snapshot: Arc::clone(&snapshot),
    });
    let local = Arc::new(LakeSoulNamespace::with_snapshot(
        client,
        provider_options,
        namespace,
        snapshot,
    ));
    let public_schema = Arc::new(PgPublicSchema::new(
        PUBLIC_SCHEMA,
        local,
        federation,
        namespace,
        user,
        access,
        acl,
        parameters,
        transaction,
        Arc::clone(&view_catalog),
    ));
    let custom = custom_schemas
        .into_iter()
        .map(|seed| {
            let provider = factory.build(&seed.name, seed.tables, seed.domains);
            (seed.name, provider)
        })
        .collect();
    Arc::new(PgLakeSoulCatalog::new(
        public_schema,
        factory,
        custom,
        Arc::new(crate::temp_table::PgTempSchema::new(temp_tables)),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
    use datafusion::error::{DataFusionError, Result};
    use lakesoul_datafusion::catalog::{
        DEFAULT_CATALOG_REFRESH_INTERVAL, LakeSoulProviderOptions,
    };
    use lakesoul_metadata::MetaDataClient;

    use super::*;

    /// Stand-in catalog used by the struct-logic tests; these never touch
    /// PostgreSQL metadata, so no real LakeSoul catalog is required.
    #[derive(Debug)]
    struct FakeCatalog;

    impl CatalogProvider for FakeCatalog {
        fn schema_names(&self) -> Vec<String> {
            vec![PUBLIC_SCHEMA.to_string()]
        }

        fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
            (name == PUBLIC_SCHEMA)
                .then(|| Arc::new(FakeSchema) as Arc<dyn SchemaProvider>)
        }

        fn register_schema(
            &self,
            _name: &str,
            _schema: Arc<dyn SchemaProvider>,
        ) -> Result<Option<Arc<dyn SchemaProvider>>> {
            Ok(None)
        }
    }

    #[derive(Debug)]
    struct FakeSchema;

    #[async_trait::async_trait]
    impl SchemaProvider for FakeSchema {
        fn table_names(&self) -> Vec<String> {
            vec![]
        }

        async fn table(
            &self,
            _name: &str,
        ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
            Ok(None)
        }

        fn table_exist(&self, _name: &str) -> bool {
            false
        }
    }

    fn fake_catalog() -> Arc<dyn CatalogProvider> {
        Arc::new(FakeCatalog)
    }

    fn fake_schema() -> Arc<dyn SchemaProvider> {
        Arc::new(FakeSchema)
    }

    fn namespaces(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// Constructs the real catalog backed by live metadata.
    fn real_catalog(namespace: &str) -> Arc<PgLakeSoulCatalog> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let client = Arc::new(
            runtime
                .block_on(async { MetaDataClient::from_env().await })
                .expect("metadata client"),
        );
        let snapshot =
            CatalogSnapshot::new(Arc::clone(&client), DEFAULT_CATALOG_REFRESH_INTERVAL);
        pg_lakesoul_catalog(
            client,
            LakeSoulProviderOptions::default(),
            namespace,
            snapshot,
        )
    }

    #[test]
    fn catalog_lists_from_the_given_snapshot() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let client = Arc::new(
            runtime
                .block_on(async { MetaDataClient::from_env().await })
                .expect("metadata client"),
        );
        let snapshot =
            CatalogSnapshot::new(Arc::clone(&client), DEFAULT_CATALOG_REFRESH_INTERVAL);
        let catalog = pg_lakesoul_catalog(
            client,
            LakeSoulProviderOptions::default(),
            "default",
            Arc::clone(&snapshot),
        );
        assert!(Arc::ptr_eq(catalog.public_schema.snapshot(), &snapshot));
    }

    #[test]
    fn catalog_names_list_all_visible_databases() {
        let list = PgDatabaseCatalogList::new(
            "sales".to_string(),
            namespaces(&["sales", "finance", "default"]),
            fake_catalog(),
        );
        assert_eq!(
            list.catalog_names(),
            vec![
                "default".to_string(),
                "finance".to_string(),
                "sales".to_string()
            ]
        );
    }

    #[test]
    fn current_database_resolves_real_catalog_others_marker() {
        let list = PgDatabaseCatalogList::new(
            "sales".to_string(),
            namespaces(&["sales", "finance"]),
            fake_catalog(),
        );

        let current = list.catalog("sales").expect("current catalog");
        assert_eq!(current.schema_names(), vec![PUBLIC_SCHEMA.to_string()]);

        let marker = list.catalog("finance").expect("marker catalog");
        assert!(
            marker.is::<EmptyDatabaseCatalog>(),
            "other databases resolve to the marker"
        );
        assert!(marker.schema_names().is_empty());
        assert!(list.catalog("unknown").is_none());
    }

    #[test]
    fn register_catalog_only_accepts_current_database() {
        let list = PgDatabaseCatalogList::new(
            "sales".to_string(),
            namespaces(&["sales", "finance"]),
            fake_catalog(),
        );

        assert!(
            list.register_catalog("finance".to_string(), fake_catalog())
                .is_none(),
            "registering into a marker database must be ignored"
        );
        assert!(
            list.register_catalog("sales".to_string(), fake_catalog())
                .is_some()
        );
    }

    #[test]
    fn marker_catalog_rejects_schema_writes() {
        let marker = EmptyDatabaseCatalog;
        assert!(marker.schema_names().is_empty());
        assert!(marker.schema(PUBLIC_SCHEMA).is_none());
        let err = marker
            .register_schema(PUBLIC_SCHEMA, fake_schema())
            .unwrap_err();
        assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
    }

    #[test]
    fn pg_lakesoul_catalog_pins_public_schema_and_rejects_others() {
        let catalog = real_catalog("sales");

        assert_eq!(catalog.schema_names(), vec![PUBLIC_SCHEMA.to_string()]);
        assert!(catalog.schema(PUBLIC_SCHEMA).is_some());
        // Other namespaces are separate PG databases, not schemas.
        assert!(catalog.schema("finance").is_none());

        let err = catalog
            .register_schema(PUBLIC_SCHEMA, fake_schema())
            .unwrap_err();
        assert!(matches!(err, DataFusionError::NotImplemented(_)), "{err}");
        assert!(catalog.deregister_schema(PUBLIC_SCHEMA, true).is_err());
    }

    #[test]
    fn pg_catalog_registers_as_virtual_schema() {
        let catalog = real_catalog("sales");
        catalog
            .register_schema("pg_catalog", fake_schema())
            .expect("pg_catalog registration");
        assert_eq!(
            catalog.schema_names(),
            vec!["pg_catalog".to_string(), PUBLIC_SCHEMA.to_string()]
        );
        assert!(catalog.schema("pg_catalog").is_some());
    }
}
