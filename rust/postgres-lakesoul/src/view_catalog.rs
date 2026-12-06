// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Connection-local catalog of PostgreSQL views.
//!
//! Views are metadata-only objects stored in `pg.views`; they are deliberately
//! not LakeSoul tables. A view is installed as a DataFusion [`ViewTable`] over
//! its stored SELECT definition. The definition is re-planned lazily when a
//! connection first sees a view created by another session.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

use datafusion::arrow::datatypes::Schema;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableProvider;
use datafusion::datasource::ViewTable;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::prelude::{SessionContext, col};
use lakesoul_common::ser::arrow_java::schema_from_table_info_metadata;
use lakesoul_metadata::{MetaDataClientRef, PgViewInfo};
use parking_lot::RwLock;

struct ViewEntry {
    info: PgViewInfo,
    provider: Arc<dyn TableProvider>,
}

/// The views visible to one connection.
pub struct ViewCatalog {
    client: MetaDataClientRef,
    namespace: String,
    context: RwLock<Weak<SessionContext>>,
    views: RwLock<BTreeMap<(String, String), ViewEntry>>,
}

impl std::fmt::Debug for ViewCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewCatalog")
            .field("namespace", &self.namespace)
            .field("views", &self.views.read().keys())
            .finish()
    }
}

impl ViewCatalog {
    pub fn new(client: MetaDataClientRef, namespace: String) -> Self {
        Self {
            client,
            namespace,
            context: RwLock::new(Weak::new()),
            views: RwLock::new(BTreeMap::new()),
        }
    }

    /// Attach the connection context used to plan view definitions.
    pub fn attach_context(&self, context: &Arc<SessionContext>) {
        *self.context.write() = Arc::downgrade(context);
    }

    pub fn table(&self, schema: &str, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.views
            .read()
            .get(&(schema.to_string(), name.to_string()))
            .map(|entry| Arc::clone(&entry.provider))
    }

    pub fn info(&self, schema: &str, name: &str) -> Option<PgViewInfo> {
        self.views
            .read()
            .get(&(schema.to_string(), name.to_string()))
            .map(|entry| entry.info.clone())
    }

    pub fn names(&self, schema: &str) -> Vec<String> {
        self.views
            .read()
            .keys()
            .filter(|(view_schema, _)| view_schema == schema)
            .map(|(_, name)| name.clone())
            .collect()
    }

    pub fn exists(&self, schema: &str, name: &str) -> bool {
        self.views
            .read()
            .contains_key(&(schema.to_string(), name.to_string()))
    }

    /// The stored `SELECT` text of one view, if it is loaded.
    pub fn definition(&self, schema: &str, name: &str) -> Option<String> {
        self.views
            .read()
            .get(&(schema.to_string(), name.to_string()))
            .map(|entry| entry.info.definition.clone())
    }

    /// The logical owner of one view, if it is loaded.
    pub fn owner(&self, schema: &str, name: &str) -> Option<String> {
        self.views
            .read()
            .get(&(schema.to_string(), name.to_string()))
            .map(|entry| entry.info.creator.clone())
    }

    /// The loaded view definitions, for catalog metadata that is derived from
    /// the stored view schema (currently comments).
    pub fn infos(&self) -> Vec<PgViewInfo> {
        self.views
            .read()
            .values()
            .map(|entry| entry.info.clone())
            .collect()
    }

    /// Plan a stored definition into a DataFusion view.
    pub async fn provider_for(
        &self,
        info: &PgViewInfo,
    ) -> Result<Arc<dyn TableProvider>> {
        let context = self.context.read().upgrade().ok_or_else(|| {
            DataFusionError::Execution(
                "view catalog is not attached to a session context".to_string(),
            )
        })?;
        let plan = context
            .state()
            .create_logical_plan(&info.definition)
            .await?;
        // `CREATE VIEW v (a, b)` stores the original SELECT text, so the
        // output names are applied from the schema saved with the view.
        let schema = schema_from_table_info_metadata(
            &info.table_schema,
            &info.table_schema_arrow_ipc,
            &info.table_schema_arrow_ipc_json_hash,
        )
        .ok()
        .filter(|schema| schema.fields().len() == plan.schema().fields().len());
        let plan = match schema {
            Some(schema) => {
                let projection = plan
                    .schema()
                    .fields()
                    .iter()
                    .zip(schema.fields())
                    .map(|(field, target)| col(field.name()).alias(target.name()))
                    .collect::<Vec<_>>();
                LogicalPlanBuilder::from(plan)
                    .project(projection)?
                    .build()?
            }
            None => plan,
        };
        Ok(Arc::new(ViewTable::new(
            plan,
            Some(info.definition.clone()),
        )))
    }

    /// Install or replace one view, returning its provider.
    pub async fn install(&self, info: PgViewInfo) -> Result<Arc<dyn TableProvider>> {
        let provider = self.provider_for(&info).await?;
        self.views.write().insert(
            (info.view_schema.clone(), info.view_name.clone()),
            ViewEntry {
                info,
                provider: Arc::clone(&provider),
            },
        );
        Ok(provider)
    }

    /// Load every view for this namespace. Views that reference other views
    /// are retried after their dependencies have been installed.
    pub async fn load_all(&self) -> Result<()> {
        let views = self
            .client
            .list_pg_views(&self.namespace)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let keys: BTreeSet<(String, String)> = views
            .iter()
            .map(|view| (view.view_schema.clone(), view.view_name.clone()))
            .collect();
        let mut pending: Vec<PgViewInfo> = views.into_iter().collect();
        loop {
            let mut failed = Vec::new();
            let mut progressed = false;
            for info in pending {
                match self.provider_for(&info).await {
                    Ok(provider) => {
                        self.views.write().insert(
                            (info.view_schema.clone(), info.view_name.clone()),
                            ViewEntry { info, provider },
                        );
                        progressed = true;
                    }
                    Err(error) => failed.push((info, error)),
                }
            }
            if failed.is_empty() {
                break;
            }
            if !progressed {
                for (info, error) in failed {
                    tracing::warn!(
                        view = %info.view_name,
                        %error,
                        "view definition could not be planned; leaving it out of this catalog"
                    );
                }
                break;
            }
            pending = failed.into_iter().map(|(info, _)| info).collect();
        }
        // Drop entries that no longer exist in metadata (or are no longer
        // visible to this connection).
        self.views.write().retain(|key, _| keys.contains(key));
        Ok(())
    }

    /// Re-read one view's metadata row before a DDL decision. Another
    /// connection may have replaced, renamed, dropped it or transferred its
    /// ownership since this catalog was loaded; the definition and schema are
    /// unchanged by an ownership transfer, so only the stored info is
    /// refreshed here. A missing row also removes a stale local entry.
    pub async fn refresh_info(&self, schema: &str, name: &str) -> Option<PgViewInfo> {
        let views = match self.client.list_pg_views(&self.namespace).await {
            Ok(views) => views,
            Err(error) => {
                tracing::warn!(%error, "re-reading view metadata failed; using the cached row");
                return self.info(schema, name);
            }
        };
        let mut entries = self.views.write();
        match views
            .into_iter()
            .find(|view| view.view_schema == schema && view.view_name == name)
        {
            Some(info) => {
                if let Some(entry) =
                    entries.get_mut(&(schema.to_string(), name.to_string()))
                {
                    entry.info = info.clone();
                }
                Some(info)
            }
            None => {
                entries.remove(&(schema.to_string(), name.to_string()));
                None
            }
        }
    }

    /// Resolve a view name that was not loaded at connection start.
    pub async fn ensure_loaded(
        &self,
        schema: &str,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(table) = self.table(schema, name) {
            return Ok(Some(table));
        }
        self.load_all().await?;
        Ok(self.table(schema, name))
    }

    pub fn remove(&self, schema: &str, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.views
            .write()
            .remove(&(schema.to_string(), name.to_string()))
            .map(|entry| Arc::clone(&entry.provider))
    }

    pub fn rename(&self, schema: &str, old: &str, new: &str) {
        let mut views = self.views.write();
        if let Some(mut entry) = views.remove(&(schema.to_string(), old.to_string())) {
            entry.info.view_name = new.to_string();
            views.insert((schema.to_string(), new.to_string()), entry);
        }
    }

    pub fn set_creator(&self, schema: &str, name: &str, creator: &str) {
        if let Some(entry) = self
            .views
            .write()
            .get_mut(&(schema.to_string(), name.to_string()))
        {
            entry.info.creator = creator.to_string();
        }
    }
}

/// Session-config extension carrying the connection's view catalog.
#[derive(Debug, Clone)]
pub struct PgViewCatalog(pub Arc<ViewCatalog>);

/// The connection's view catalog, when one is installed.
pub fn view_catalog(context: &SessionContext) -> Option<Arc<ViewCatalog>> {
    context
        .state()
        .config()
        .get_extension::<PgViewCatalog>()
        .map(|catalog| Arc::clone(&catalog.0))
}

/// Decode the Arrow schema stored with a view definition.
pub fn view_schema(info: &PgViewInfo) -> Option<Schema> {
    schema_from_table_info_metadata(
        &info.table_schema,
        &info.table_schema_arrow_ipc,
        &info.table_schema_arrow_ipc_json_hash,
    )
    .ok()
}
