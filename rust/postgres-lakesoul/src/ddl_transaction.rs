// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Deferred table and schema DDL for PostgreSQL transaction blocks.
//!
//! A block does not write metadata when the statement runs. It records the
//! change here, keeps a session-local catalog overlay so later statements see
//! the pending definition, and publishes everything with the block's data
//! commits in one metadata transaction at `COMMIT`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::catalog::SchemaProvider;
use datafusion::datasource::TableProvider;
use lakesoul_metadata::{
    MetadataChangeSet, PgSchemaChange, PgViewChange, PgViewInfo, TableAlteration,
    TableDefinitionUpdate, TransactionTableCommit,
};
use lakesoul_metadata_proto::entity::TableInfo;

/// Key of a table or view in the block overlay. Both components are kept:
/// `public.foo` and `marts.foo` are different relations even though the
/// published metadata lookup for `public` is namespace+name only.
pub(crate) fn pending_key(schema: &str, name: &str) -> String {
    format!("{schema}.{name}")
}

/// The session-local view of unpublished DDL.
///
/// `PgPublicSchema` consults this before the published metadata view; the
/// transaction hook keeps it in step with [`DdlChanges`].
#[derive(Debug, Default, Clone)]
pub(crate) struct PendingCatalog {
    /// Tables whose provider differs from the published one (`CREATE` or
    /// `ALTER`).
    pub(crate) tables: BTreeMap<String, Arc<dyn TableProvider>>,
    /// Tables hidden because the block dropped them.
    pub(crate) hidden: HashSet<String>,
    /// Views created or replaced in the block.
    pub(crate) views: BTreeMap<String, Arc<dyn TableProvider>>,
    /// Definitions of the views in `views`, for later RENAME/DROP in the block.
    pub(crate) view_infos: BTreeMap<String, PgViewInfo>,
    /// Views hidden because the block dropped them.
    pub(crate) hidden_views: HashSet<String>,
    /// Custom schemas created in the block, or materialized for a later
    /// statement of the block.
    pub(crate) schemas: BTreeMap<String, Arc<dyn SchemaProvider>>,
    /// Schemas hidden because the block dropped them.
    pub(crate) hidden_schemas: HashSet<String>,
}

impl PendingCatalog {
    pub(crate) fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.tables.get(name).cloned()
    }

    pub(crate) fn is_hidden(&self, name: &str) -> bool {
        self.hidden.contains(name)
    }

    pub(crate) fn register(&mut self, name: String, provider: Arc<dyn TableProvider>) {
        self.hidden.remove(&name);
        self.tables.insert(name, provider);
    }

    pub(crate) fn hide(&mut self, name: String) {
        self.tables.remove(&name);
        self.hidden.insert(name);
    }

    pub(crate) fn remove(&mut self, name: &str) {
        self.tables.remove(name);
        self.hidden.remove(name);
    }

    pub(crate) fn view(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.views.get(name).cloned()
    }

    pub(crate) fn is_view_hidden(&self, name: &str) -> bool {
        self.hidden_views.contains(name)
    }

    pub(crate) fn register_view(
        &mut self,
        name: String,
        provider: Arc<dyn TableProvider>,
        info: PgViewInfo,
    ) {
        self.hidden_views.remove(&name);
        self.views.insert(name.clone(), provider);
        self.view_infos.insert(name, info);
    }

    pub(crate) fn view_info(&self, name: &str) -> Option<PgViewInfo> {
        self.view_infos.get(name).cloned()
    }

    pub(crate) fn hide_view(&mut self, name: String) {
        self.views.remove(&name);
        self.view_infos.remove(&name);
        self.hidden_views.insert(name);
    }

    pub(crate) fn view_names(&self, schema: &str) -> Vec<String> {
        let prefix = format!("{schema}.");
        let mut names: Vec<String> = self
            .views
            .keys()
            .filter_map(|key| key.strip_prefix(&prefix).map(str::to_string))
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// The block's pending schema provider, or `Some(None)` when the block
    /// dropped the schema. `None` means the block has no opinion.
    pub(crate) fn schema(&self, name: &str) -> Option<Option<Arc<dyn SchemaProvider>>> {
        if let Some(schema) = self.schemas.get(name) {
            return Some(Some(Arc::clone(schema)));
        }
        self.hidden_schemas.contains(name).then_some(None)
    }

    pub(crate) fn register_schema(
        &mut self,
        name: String,
        provider: Arc<dyn SchemaProvider>,
    ) {
        self.hidden_schemas.remove(&name);
        self.schemas.insert(name, provider);
    }

    pub(crate) fn hide_schema(&mut self, name: String) {
        self.schemas.remove(&name);
        self.hidden_schemas.insert(name);
    }

    pub(crate) fn is_schema_hidden(&self, name: &str) -> bool {
        self.hidden_schemas.contains(name)
    }

    /// Merge the overlay into a published schema listing.
    pub(crate) fn schema_names(&self, mut published: Vec<String>) -> Vec<String> {
        published.retain(|name| !self.hidden_schemas.contains(name));
        for name in self.schemas.keys() {
            if !published.iter().any(|existing| existing == name) {
                published.push(name.clone());
            }
        }
        published
    }

    /// Merge the overlay into a published view-name listing.
    pub(crate) fn merge_view_names(
        &self,
        schema: &str,
        mut published: Vec<String>,
    ) -> Vec<String> {
        published.retain(|name| !self.hidden_views.contains(&pending_key(schema, name)));
        for key in self.views.keys() {
            if let Some(name) = key.strip_prefix(&format!("{schema}."))
                && !published.iter().any(|existing| existing == name)
            {
                published.push(name.to_string());
            }
        }
        published
    }

    /// Merge the overlay into a published table-name listing.
    pub(crate) fn table_names(
        &self,
        schema: &str,
        mut published: Vec<String>,
    ) -> Vec<String> {
        let prefix = format!("{schema}.");
        published.retain(|name| !self.hidden.contains(&pending_key(schema, name)));
        for key in self.tables.keys() {
            if let Some(name) = key.strip_prefix(&prefix)
                && !published.iter().any(|existing| existing == name)
            {
                published.push(name.to_string());
            }
        }
        published
    }
}

/// A table created in the block.
#[derive(Debug, Clone)]
pub(crate) struct PendingCreate {
    pub(crate) table_info: TableInfo,
}

/// A table whose definition changed in the block.
#[derive(Debug, Clone)]
pub(crate) struct PendingAlter {
    /// The definition the block started from.
    pub(crate) expected: TableInfo,
    /// Everything the block changed, folded into one update.
    pub(crate) update: TableDefinitionUpdate,
    /// The effective definition later statements use.
    pub(crate) final_info: TableInfo,
}

/// One net PostgreSQL schema change in a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SchemaChange {
    Create {
        if_not_exists: bool,
        creator: String,
        domain: String,
    },
    Drop {
        if_exists: bool,
    },
}

/// A normalized set of table DDL staged by one transaction block.
#[derive(Debug, Default, Clone)]
pub(crate) struct DdlChanges {
    /// Net creates (`CREATE` not cancelled by a later `DROP`).
    pub(crate) creates: BTreeMap<String, PendingCreate>,
    /// Net alters; a create that is later altered stays in `creates`.
    pub(crate) alters: BTreeMap<String, PendingAlter>,
    /// Net drops.
    pub(crate) drops: BTreeMap<String, TableInfo>,
    /// Table ids whose staged data must never be published (dropped tables,
    /// or tables created and dropped again).
    pub(crate) discarded: HashSet<String>,
    /// View changes in statement order.
    pub(crate) views: Vec<PgViewChange>,
    /// Net schema creates and drops. `CREATE s; DROP s` and `DROP s;
    /// CREATE s` cancel; only the published registry row matters.
    pub(crate) schemas: BTreeMap<String, SchemaChange>,
    /// Whether any staged object carries a comment. `COMMIT` reloads the
    /// session comment view only when this is set; ordinary table DDL does
    /// not pay for a catalog scan.
    pub(crate) comments_changed: bool,
}

impl DdlChanges {
    pub(crate) fn metadata_changeset(
        &self,
        namespace: &str,
        data: Vec<TransactionTableCommit>,
    ) -> MetadataChangeSet {
        MetadataChangeSet {
            creates: self
                .creates
                .values()
                .map(|create| create.table_info.clone())
                .collect(),
            alters: self
                .alters
                .values()
                .map(|alter| TableAlteration {
                    expected: alter.expected.clone(),
                    update: alter.update.clone(),
                })
                .collect(),
            drops: self.drops.values().cloned().collect(),
            data,
            views: self.views.clone(),
            schemas: self
                .schemas
                .iter()
                .map(|(schema, change)| match change {
                    SchemaChange::Create {
                        if_not_exists,
                        creator,
                        domain,
                    } => PgSchemaChange::Create {
                        namespace: namespace.to_string(),
                        schema: schema.clone(),
                        creator: creator.clone(),
                        domain: domain.clone(),
                        if_not_exists: *if_not_exists,
                    },
                    SchemaChange::Drop { if_exists } => PgSchemaChange::Drop {
                        namespace: namespace.to_string(),
                        schema: schema.clone(),
                        if_exists: *if_exists,
                    },
                })
                .collect(),
        }
    }

    /// The effective definition of a table visible in this block, if the
    /// block created or altered it.
    pub(crate) fn table_info(&self, name: &str) -> Option<TableInfo> {
        self.creates
            .get(name)
            .map(|create| create.table_info.clone())
            .or_else(|| self.alters.get(name).map(|alter| alter.final_info.clone()))
    }

    /// Record a net schema create, cancelling an earlier drop of the same
    /// empty schema.
    pub(crate) fn record_schema_create(
        &mut self,
        name: &str,
        if_not_exists: bool,
        creator: String,
        domain: String,
    ) {
        match self.schemas.get(name).cloned() {
            Some(SchemaChange::Drop { .. }) => {
                self.schemas.remove(name);
            }
            Some(SchemaChange::Create { .. }) => {}
            None => {
                self.schemas.insert(
                    name.to_string(),
                    SchemaChange::Create {
                        if_not_exists,
                        creator,
                        domain,
                    },
                );
            }
        }
    }

    /// Record a net schema drop, cancelling an earlier create of the same
    /// schema in this block.
    pub(crate) fn record_schema_drop(&mut self, name: &str, if_exists: bool) {
        match self.schemas.get(name).cloned() {
            Some(SchemaChange::Create { .. }) => {
                self.schemas.remove(name);
            }
            Some(SchemaChange::Drop { .. }) => {}
            None => {
                self.schemas
                    .insert(name.to_string(), SchemaChange::Drop { if_exists });
            }
        }
    }

    /// Whether the block staged no table, view or schema DDL.
    pub(crate) fn is_empty(&self) -> bool {
        self.creates.is_empty()
            && self.alters.is_empty()
            && self.drops.is_empty()
            && self.views.is_empty()
            && self.schemas.is_empty()
    }

    pub(crate) fn is_dropped_id(&self, table_id: &str) -> bool {
        self.discarded.contains(table_id)
            || self.drops.values().any(|table| table.table_id == table_id)
    }
}

/// Apply a planned definition update to a table-info clone.
pub(crate) fn apply_update(
    table_info: &TableInfo,
    update: &TableDefinitionUpdate,
) -> TableInfo {
    let mut updated = table_info.clone();
    if let Some((schema, ipc, hash)) = &update.schema {
        updated.table_schema = schema.clone();
        updated.table_schema_arrow_ipc = ipc.clone();
        updated.table_schema_arrow_ipc_json_hash = hash.clone();
    }
    if let Some(properties) = &update.properties {
        updated.properties = properties.to_string();
    }
    updated
}

/// Fold a later definition update into the first one of the same block.
pub(crate) fn merge_update(
    first: &mut TableDefinitionUpdate,
    later: TableDefinitionUpdate,
) {
    if later.schema.is_some() {
        first.schema = later.schema;
    }
    if later.properties.is_some() {
        first.properties = later.properties;
    }
}

/// Permissions a block grants on tables it creates but has not published yet.
#[derive(Debug, Default, Clone)]
pub(crate) struct PendingAcl {
    /// Names created in this block; the connection may use them as its own.
    pub(crate) created: HashSet<String>,
}

impl PendingAcl {
    pub(crate) fn can_access(&self, schema: &str, name: &str) -> bool {
        self.created.contains(&pending_key(schema, name))
    }
}
