// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The [`datafusion::catalog::SchemaProvider`] implementation for the LakeSoul.

use std::collections::{BTreeSet, HashMap};
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::catalog::SchemaProvider;
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::error::Result as DFResult;
use lakesoul_metadata::error::LakeSoulMetaDataError;
use lakesoul_metadata::{MetaDataClientRef, PUBLIC_PG_SCHEMA};
use lakesoul_metadata_proto::entity::TableInfo;
use rootcause::compat::boxed_error::IntoBoxedError;
use rootcause::prelude::ResultExt;
use rootcause::report;

use crate::Result;
use crate::catalog::LakeSoulProviderOptions;
use crate::catalog::snapshot::{
    CatalogSnapshot, DEFAULT_CATALOG_REFRESH_INTERVAL, wait_on_runtime,
};
use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::error::df_external_err;
use crate::lakesoul_table::LakeSoulTable;
use crate::lakesoul_table::helpers::case_fold_table_name;

/// A built table provider together with the exact metadata it was built from.
///
/// Building the provider parses the table schema, the table properties and the
/// IO configuration, so a workload that resolves the same table on every
/// statement pays that cost per statement.  The provider is deterministic in
/// the table metadata (and the catalog's provider options), so it can be
/// reused as long as both are unchanged; the table metadata itself is still
/// read from the catalog on every lookup, so a schema or property change is
/// picked up immediately.
struct CachedTableProvider {
    table_info: TableInfo,
    provider_options: String,
    /// Identity of the metadata client the provider was built from.  A
    /// provider holds that client (and its read-replica routing), so it must
    /// never be reused by a session bound to another client.
    client: usize,
    provider: Arc<dyn TableProvider>,
}

#[derive(Default)]
pub(super) struct TableProviderCache {
    entries: Mutex<HashMap<(String, String, usize), CachedTableProvider>>,
}

const TABLE_PROVIDER_CACHE_ENTRIES: usize = 256;

/// Whether the provider cache is enabled (`LAKESOUL_TABLE_PROVIDER_CACHE=0`
/// turns it off for A/B runs).
fn table_provider_cache_enabled() -> bool {
    !std::env::var("LAKESOUL_TABLE_PROVIDER_CACHE").is_ok_and(|value| value == "0")
}

/// Fingerprint of the catalog options that go into a provider.
fn provider_options_fingerprint(options: &LakeSoulProviderOptions) -> String {
    let mut object_store_options: Vec<(String, String)> = options
        .object_store_options
        .clone()
        .into_inner()
        .into_iter()
        .collect();
    object_store_options.sort();
    format!(
        "{}|{}|{:?}|{:?}|deferred={:?}",
        options.parquet_force_view_types,
        options.pushdown_filters,
        object_store_options,
        options.vector_field_metadata,
        // A transaction block's deferred-commit handle is part of the
        // provider's behaviour (staged rows must stay invisible to index
        // shards), so a provider built for a block may not be reused by a
        // statement outside it.
        options
            .deferred_commit
            .as_ref()
            .map(|commit| Arc::as_ptr(commit) as *const () as usize),
    )
}

impl TableProviderCache {
    fn get(
        &self,
        namespace: &str,
        name: &str,
        table_info: &TableInfo,
        provider_options: &str,
        client: usize,
    ) -> Option<Arc<dyn TableProvider>> {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = entries.get(&(namespace.to_string(), name.to_string(), client))?;
        if &entry.table_info != table_info
            || entry.provider_options != provider_options
            || entry.client != client
        {
            return None;
        }
        Some(Arc::clone(&entry.provider))
    }

    fn store(
        &self,
        namespace: &str,
        name: &str,
        table_info: TableInfo,
        provider_options: String,
        client: usize,
        provider: Arc<dyn TableProvider>,
    ) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if entries.len() >= TABLE_PROVIDER_CACHE_ENTRIES {
            entries.clear();
        }
        entries.insert(
            (namespace.to_string(), name.to_string(), client),
            CachedTableProvider {
                table_info,
                provider_options,
                client,
                provider,
            },
        );
    }
}

/// A [`SchemaProvider`] that query from LakeSoul metadata.
pub struct LakeSoulNamespace {
    metadata_client: MetaDataClientRef,
    provider_options: LakeSoulProviderOptions,
    namespace: String,
    /// Namespace/table view backing the synchronous listing methods.
    snapshot: Arc<CatalogSnapshot>,
    table_provider_cache: Arc<TableProviderCache>,
    /// PostgreSQL schema this view resolves. `public` uses the shared
    /// namespace snapshot; a custom schema is PG-only and has no
    /// `table_name_id` rows.
    pg_schema: String,
    /// Table names and domains of a custom PG schema, preloaded at session
    /// start and updated by local DDL.
    schema_tables: Mutex<BTreeSet<String>>,
    schema_domains: Mutex<HashMap<String, String>>,
}

impl LakeSoulNamespace {
    /// Builds a namespace backed by its own metadata snapshot, refreshed in
    /// the background every [`DEFAULT_CATALOG_REFRESH_INTERVAL`].
    ///
    /// Prefer [`Self::with_snapshot`] when several namespaces belong to one
    /// catalog: they then share a single refresher.
    pub fn new(
        meta_data_client_ref: MetaDataClientRef,
        provider_options: LakeSoulProviderOptions,
        namespace: &str,
    ) -> Self {
        let snapshot = CatalogSnapshot::new(
            Arc::clone(&meta_data_client_ref),
            DEFAULT_CATALOG_REFRESH_INTERVAL,
        );
        Self::with_snapshot(meta_data_client_ref, provider_options, namespace, snapshot)
    }

    /// Builds a namespace listing its tables from `snapshot`.
    ///
    /// The catalog adapters use this to share the factory's snapshot.
    pub fn with_snapshot(
        meta_data_client_ref: MetaDataClientRef,
        provider_options: LakeSoulProviderOptions,
        namespace: &str,
        snapshot: Arc<CatalogSnapshot>,
    ) -> Self {
        Self::with_snapshot_and_provider_cache(
            meta_data_client_ref,
            provider_options,
            namespace,
            snapshot,
            Arc::new(TableProviderCache::default()),
        )
    }

    pub(super) fn with_snapshot_and_provider_cache(
        meta_data_client_ref: MetaDataClientRef,
        provider_options: LakeSoulProviderOptions,
        namespace: &str,
        snapshot: Arc<CatalogSnapshot>,
        table_provider_cache: Arc<TableProviderCache>,
    ) -> Self {
        debug!(
            "LakeSoulNamespace::new - Creating new namespace: {}",
            namespace
        );
        Self {
            metadata_client: meta_data_client_ref,
            provider_options,
            namespace: namespace.to_string(),
            snapshot,
            table_provider_cache,
            pg_schema: PUBLIC_PG_SCHEMA.to_string(),
            schema_tables: Mutex::new(BTreeSet::new()),
            schema_domains: Mutex::new(HashMap::new()),
        }
    }

    /// Builds a namespace view for one PostgreSQL schema. `tables` and
    /// `domains` are the rows the session loaded from `table_info`; only
    /// non-public schemas use this path.
    pub fn with_pg_schema(
        meta_data_client_ref: MetaDataClientRef,
        provider_options: LakeSoulProviderOptions,
        namespace: &str,
        schema: &str,
        snapshot: Arc<CatalogSnapshot>,
        tables: impl IntoIterator<Item = String>,
        domains: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        Self {
            metadata_client: meta_data_client_ref,
            provider_options,
            namespace: namespace.to_string(),
            snapshot,
            table_provider_cache: Arc::new(TableProviderCache::default()),
            pg_schema: schema.to_string(),
            schema_tables: Mutex::new(tables.into_iter().collect()),
            schema_domains: Mutex::new(domains.into_iter().collect()),
        }
    }

    /// The PostgreSQL schema this namespace view resolves.
    pub fn pg_schema(&self) -> &str {
        &self.pg_schema
    }

    /// The RBAC domain of a table in this schema, if the session loaded it.
    pub fn table_domain(&self, name: &str) -> Option<String> {
        if self.pg_schema == PUBLIC_PG_SCHEMA {
            return self.snapshot.table_domain(&self.namespace, name);
        }
        self.schema_domains.lock().unwrap().get(name).cloned()
    }

    /// Note one locally created or dropped table in a custom schema.
    pub fn note_schema_table(&self, name: &str, domain: Option<&str>, present: bool) {
        if self.pg_schema == PUBLIC_PG_SCHEMA {
            return;
        }
        let mut tables = self.schema_tables.lock().unwrap();
        let mut domains = self.schema_domains.lock().unwrap();
        if present {
            tables.insert(name.to_string());
            if let Some(domain) = domain {
                domains.insert(name.to_string(), domain.to_string());
            }
        } else {
            tables.remove(name);
            domains.remove(name);
        }
    }

    /// Refreshes the cached names of a custom schema from metadata.
    pub async fn refresh_pg_schema(&self) -> Result<()> {
        if self.pg_schema == PUBLIC_PG_SCHEMA {
            return Ok(());
        }
        let tables = self
            .metadata_client
            .list_table_infos_by_schema(&self.namespace, &self.pg_schema)
            .await?;
        let names = tables.iter().map(|table| table.table_name.clone());
        let domains = tables
            .iter()
            .map(|table| (table.table_name.clone(), table.domain.clone()));
        *self.schema_tables.lock().unwrap() = names.collect();
        *self.schema_domains.lock().unwrap() = domains.collect();
        Ok(())
    }

    /// Refreshes the snapshot this namespace lists its tables from.
    pub async fn refresh(&self) -> Result<()> {
        self.snapshot.refresh().await
    }

    /// The metadata view this namespace lists from, shared with the other
    /// namespaces of the same catalog.
    pub fn snapshot(&self) -> &Arc<CatalogSnapshot> {
        &self.snapshot
    }

    pub fn metadata_client(&self) -> MetaDataClientRef {
        debug!("LakeSoulNamespace::metadata_client - Getting metadata client");
        self.metadata_client.clone()
    }

    pub fn namespace(&self) -> &str {
        debug!(
            "LakeSoulNamespace::namespace - Getting namespace: {}",
            &self.namespace
        );
        &self.namespace
    }

    /// Removes table `name` when `allowed` accepts its current definition,
    /// and returns it; `Ok(None)` when no such table exists or `allowed`
    /// refuses it, which leaves it untouched.
    ///
    /// `allowed` sees the exact row that is deleted: the table is resolved
    /// once and deleted by its `table_id`, so a table that replaced the name
    /// since a caller's earlier, possibly stale, check is judged on its own
    /// definition, and one that replaces it during this call is not deleted.
    pub fn deregister_table_if<F>(
        &self,
        name: &str,
        allowed: F,
    ) -> DFResult<Option<Arc<dyn TableProvider>>>
    where
        F: FnOnce(&TableInfo) -> bool + Send + 'static,
    {
        debug!(
            "LakeSoulNamespace::deregister_table - Deregistering table '{}' from namespace '{}'",
            name, &self.namespace
        );
        let name = case_fold_table_name(name);
        info!("deregister_table: {:?} {:?}", name, &self.namespace);
        if self.pg_schema != PUBLIC_PG_SCHEMA {
            let client = self.metadata_client.clone();
            let table_name = name.to_string();
            let namespace = self.namespace.clone();
            let schema = self.pg_schema.clone();
            let pushdown_filters = self.provider_options.pushdown_filters;
            let provider: Option<Arc<dyn TableProvider>> = wait_on_runtime(async move {
                let table = match LakeSoulTable::for_namespace_schema_and_name(
                    &namespace,
                    &schema,
                    &table_name,
                    Some(client.clone()),
                )
                .await
                {
                    Ok(table) => table,
                    Err(error) => match error.current_context() {
                        LakeSoulMetaDataError::NotFound(_) => return Ok(None),
                        _ => return Err(report!("get table info failed")),
                    },
                };
                let table_info = table.table_info();
                if !allowed(&table_info) {
                    return Ok(None);
                }
                if !client
                    .delete_table_by_table_id_cascade_if_exists(
                        &table_info.table_id,
                        &table_info.table_path,
                    )
                    .await
                    .context("delete table info failed")?
                {
                    return Ok(None);
                }
                Ok(Some(table.as_provider(pushdown_filters).await?))
            })
            .map_err(df_external_err)?;
            self.note_schema_table(&name, None, false);
            self.snapshot.refresh_after_write();
            return Ok(provider);
        }
        let client = self.metadata_client.clone();
        let table_name = name.to_string();
        let namespace = self.namespace.clone();
        let pushdown_filters = self.provider_options.pushdown_filters;
        let provider: Option<Arc<dyn TableProvider>> = wait_on_runtime(async move {
            match LakeSoulTable::for_namespace_and_name(
                &namespace,
                &table_name,
                Some(client.clone()),
            )
            .await
            {
                Ok(table) => {
                    debug!("get table provider success");
                    let table_info = table.table_info();
                    if !allowed(&table_info) {
                        info!(
                            "deregister_table: {namespace}.{table_name} ({}) refused",
                            table_info.table_id
                        );
                        return Ok(None);
                    }
                    let deleted = client
                        .delete_table_by_table_id_cascade_if_exists(
                            &table_info.table_id,
                            &table_info.table_path,
                        )
                        .await
                        .context("delete table info failed")?;
                    if !deleted {
                        return Ok(None);
                    }
                    Ok(Some(table.as_provider(pushdown_filters).await?))
                }
                Err(report) => match report.current_context() {
                    LakeSoulMetaDataError::NotFound(_) => Ok(None),
                    _ => Err(report!("get table info failed")),
                },
            }
        })
        .map_err(df_external_err)?;
        // Published to the view: the write must be visible to the next listing,
        // while a listing failure must never turn an already committed write
        // into an error for the caller. After a refusal it lets a stale view
        // converge.
        self.snapshot.refresh_after_write();
        Ok(provider)
    }
}

impl Debug for LakeSoulNamespace {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LakeSoulNamespace{...}").finish()
    }
}

#[async_trait]
impl SchemaProvider for LakeSoulNamespace {
    /// query table_name_id by namespace
    fn table_names(&self) -> Vec<String> {
        debug!(
            "LakeSoulNamespace::table_names - Getting all tables for namespace: {}",
            &self.namespace
        );
        if self.pg_schema != PUBLIC_PG_SCHEMA {
            // The local set carries this connection's just-created tables;
            // the shared snapshot carries tables created by peers.
            let mut names: BTreeSet<String> = self
                .snapshot
                .schema_tables(&self.namespace, &self.pg_schema)
                .into_iter()
                .collect();
            names.extend(self.schema_tables.lock().unwrap().iter().cloned());
            return names.into_iter().collect();
        }
        // Answered from the catalog snapshot: this trait method is synchronous
        // and BI clients call it concurrently, so it must not block on a
        // metadata query.
        self.snapshot.ensure_loaded();
        if !self.snapshot.has_namespace(&self.namespace) {
            self.snapshot.spawn_refresh_if_stale();
        }
        self.snapshot.tables(&self.namespace)
    }

    /// Search table by name
    /// return LakeSoulListing table
    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        debug!(
            "LakeSoulNamespace::table - Looking up table '{}' in namespace '{}'",
            name, &self.namespace
        );
        let name = case_fold_table_name(name);
        if self.pg_schema != PUBLIC_PG_SCHEMA {
            let table = match LakeSoulTable::for_namespace_schema_and_name(
                &self.namespace,
                &self.pg_schema,
                &name,
                Some(self.metadata_client()),
            )
            .await
            {
                Ok(table) => table,
                Err(error) => {
                    debug!(
                        "table {}.{}.{} not found: {}",
                        self.namespace, self.pg_schema, name, error
                    );
                    return Ok(None);
                }
            };
            if let Some(sink) = self
                .provider_options
                .deferred_commit
                .as_ref()
                .and_then(|handle| handle.get())
            {
                sink.lock_table(&self.metadata_client, &table.table_info())
                    .await?;
            }
            let provider = table
                .as_provider_without_session(self.provider_options.clone())
                .await
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
            return Ok(Some(provider));
        }
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_lookup = std::time::Instant::now();
        let table = match super::metadata_cache::table(
            super::metadata_cache::table_key(
                &self.metadata_client(),
                &self.namespace,
                &name,
            ),
            LakeSoulTable::for_namespace_and_name(
                &self.namespace,
                &name,
                Some(self.metadata_client()),
            ),
        )
        .await
        {
            Ok(t) => t,
            Err(e) => {
                debug!("table {}.{} not found: {}", self.namespace, name, e);
                return Ok(None);
            }
        };
        // IVM state and derived-step tables are implementation details. They
        // must not resolve as user relations even by their generated name.
        if lakesoul_metadata::acl::ivm_internal(&table.table_info().properties) {
            debug!(
                "table {}.{} is IVM-internal and hidden from user SQL",
                self.namespace, name
            );
            return Ok(None);
        }
        if let Some(sink) = self
            .provider_options
            .deferred_commit
            .as_ref()
            .and_then(|handle| handle.get())
        {
            sink.lock_table(&self.metadata_client, &table.table_info())
                .await?;
        }
        info!(
            "found table: {}.{} table_id: {}",
            &self.namespace,
            table,
            table.table_info().table_id
        );

        let table_info_ms = t_lookup.elapsed().as_secs_f64() * 1000.0;
        // Building the provider is deterministic in the table metadata and the
        // catalog options, both of which are validated here, so a statement
        // resolving an unchanged table reuses it.
        let cache_enabled = table_provider_cache_enabled();
        let options_fingerprint =
            cache_enabled.then(|| provider_options_fingerprint(&self.provider_options));
        if let Some(options) = options_fingerprint.as_deref()
            && let Some(provider) = self.table_provider_cache.get(
                &self.namespace,
                &name,
                table.table_info().as_ref(),
                options,
                Arc::as_ptr(&self.metadata_client) as *const () as usize,
            )
        {
            if profile {
                debug!(
                    table_info_ms,
                    total_ms = t_lookup.elapsed().as_secs_f64() * 1000.0,
                    cached = true,
                    "lakesoul catalog table lookup"
                );
            }
            return Ok(Some(provider));
        }
        let t_provider = std::time::Instant::now();
        let provider = table
            .as_provider_without_session(self.provider_options.clone())
            .await
            .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
        if let Some(options) = options_fingerprint {
            self.table_provider_cache.store(
                &self.namespace,
                &name,
                table.table_info().as_ref().clone(),
                options,
                Arc::as_ptr(&self.metadata_client) as *const () as usize,
                Arc::clone(&provider),
            );
        }
        if profile {
            debug!(
                table_info_ms,
                provider_ms = t_provider.elapsed().as_secs_f64() * 1000.0,
                total_ms = t_lookup.elapsed().as_secs_f64() * 1000.0,
                cached = false,
                "lakesoul catalog table lookup"
            );
        }
        Ok(Some(provider))
    }

    /// If supported by the implementation, adds a new table to this schema.
    /// If a table of the same name existed before, it returns "Table already exists" error.
    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        debug!(
            "LakeSoulNamespace::register_table - Registering table '{}' in namespace '{}'",
            name, &self.namespace
        );
        // 获取表的 schema
        let _schema = table.schema();

        let lakesoul_table =
            table
                .downcast_ref::<LakeSoulTableProvider>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Table is not a LakeSoulTableProvider".to_string(),
                    )
                })?;

        let client = self.metadata_client.clone();
        let table_info = lakesoul_table.table_info().as_ref().clone();
        let pg_schema = self.pg_schema.clone();
        let noted_name = table_info.table_name.clone();
        let noted_domain = table_info.domain.clone();
        // Let PostgreSQL's unique constraint arbitrate concurrent creators.
        // A check followed by create is racy even when the check reads live
        // metadata: two sessions can both observe the table as absent.
        let created = wait_on_runtime(async move {
            client
                .create_table_if_not_exists(table_info)
                .await
                .map_err(|e| report!(e).into_dynamic())
        })
        .map_err(|rep| DataFusionError::External(rep.into_boxed_error()))?;
        let existed = !created;
        if pg_schema == PUBLIC_PG_SCHEMA {
            // Published to the view: the write must be visible to the next
            // listing, while a listing failure must never turn an already
            // committed write into an error for the caller.
            self.snapshot.refresh_after_write();
        } else if created {
            self.note_schema_table(&noted_name, Some(&noted_domain), true);
            self.snapshot.refresh_after_write();
        }
        Ok(existed.then(|| Arc::clone(&table)))
    }
    /// If supported by the implementation, removes an existing table from this schema and returns it.
    /// If no table of that name exists, returns Ok(None).
    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.deregister_table_if(name, |_| true)
    }

    /// Check if the table exists in the namespace.
    fn table_exist(&self, name: &str) -> bool {
        debug!(
            "LakeSoulNamespace::table_exist - Checking existence of table '{}' in namespace '{}'",
            name, &self.namespace
        );
        info!("table_exist: {:?} {:?}", name, &self.namespace);
        if self.pg_schema != PUBLIC_PG_SCHEMA {
            return self.snapshot.is_schema_table_exists(
                &self.namespace,
                &self.pg_schema,
                name,
            ) || self.schema_tables.lock().unwrap().contains(name);
        }
        // Answered from the snapshot; see `table_names`.
        self.snapshot.ensure_loaded();
        let exists = self.snapshot.is_table_exists(&self.namespace, name);
        if !exists {
            // Unknown namespace *or* a table created since the last refresh:
            // converge in the background instead of reporting a permanent miss.
            self.snapshot.spawn_refresh_if_stale();
        }
        exists
    }
}
