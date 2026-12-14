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
    MetadataChangeSet, NamespaceCommentChange, PgSchemaChange, PgViewChange, PgViewInfo,
    TableAlteration, TableDefinitionUpdate, TransactionTableCommit,
};
use lakesoul_metadata_proto::entity::TableInfo;

use crate::schema_catalog::SchemaEntry;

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

    /// Move the pending overlay of a schema to its new name.
    pub(crate) fn rename_schema(&mut self, old: &str, new: &str) {
        if let Some(schema) = self.schemas.remove(old) {
            self.schemas.insert(new.to_string(), schema);
        }
        if self.hidden_schemas.remove(old) {
            self.hidden_schemas.insert(new.to_string());
        }
        let old_prefix = format!("{old}.");
        let new_prefix = format!("{new}.");
        rename_prefix(&mut self.tables, &old_prefix, &new_prefix);
        rename_prefix(&mut self.views, &old_prefix, &new_prefix);
        rename_prefix(&mut self.view_infos, &old_prefix, &new_prefix);
        for info in self.view_infos.values_mut() {
            if info.view_schema == old {
                info.view_schema = new.to_string();
            }
        }
        rename_set(&mut self.hidden, &old_prefix, &new_prefix);
        rename_set(&mut self.hidden_views, &old_prefix, &new_prefix);
    }

    /// Remove every pending relation of a dropped schema, including objects
    /// created earlier in the same block.
    pub(crate) fn remove_schema(&mut self, schema: &str) {
        let prefix = format!("{schema}.");
        self.schemas.remove(schema);
        self.hidden_schemas.remove(schema);
        self.tables.retain(|key, _| !key.starts_with(&prefix));
        self.views.retain(|key, _| !key.starts_with(&prefix));
        self.view_infos.retain(|key, _| !key.starts_with(&prefix));
        self.hidden.retain(|key| !key.starts_with(&prefix));
        self.hidden_views.retain(|key| !key.starts_with(&prefix));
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

/// The final state of one schema touched by the block.
///
/// States are keyed by the schema's **final** name. `original` is the name
/// the schema had in published metadata, or `None` when the block created it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingSchema {
    pub(crate) original: Option<String>,
    pub(crate) creator: String,
    pub(crate) domain: String,
    pub(crate) comment: Option<String>,
    pub(crate) owner_changed: bool,
    pub(crate) comment_changed: bool,
    pub(crate) if_not_exists: bool,
}

/// One published schema the block dropped, keyed by its name before rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingSchemaDrop {
    pub(crate) if_exists: bool,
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
    /// Final state of every schema touched by the block, keyed by final name.
    pub(crate) schemas: BTreeMap<String, PendingSchema>,
    /// Published schemas the block dropped, keyed by their pre-rename name.
    pub(crate) schema_drops: BTreeMap<String, PendingSchemaDrop>,
    /// A staged `COMMENT ON SCHEMA public`; `public` is implicit, so it is
    /// stored on the namespace row.
    pub(crate) public_comment: Option<Option<String>>,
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
            schemas: self.schema_changes(namespace),
            namespace_comments: self.public_comment.clone().map_or_else(
                Vec::new,
                |comment| {
                    vec![NamespaceCommentChange {
                        namespace: namespace.to_string(),
                        comment,
                    }]
                },
            ),
        }
    }

    fn schema_changes(&self, namespace: &str) -> Vec<PgSchemaChange> {
        let mut changes = Vec::new();
        for (schema, drop) in &self.schema_drops {
            changes.push(PgSchemaChange::Drop {
                namespace: namespace.to_string(),
                schema: schema.clone(),
                if_exists: drop.if_exists,
            });
        }
        for (schema, state) in &self.schemas {
            if let Some(original) = &state.original
                && original != schema
            {
                changes.push(PgSchemaChange::Rename {
                    namespace: namespace.to_string(),
                    schema: original.clone(),
                    new_schema: schema.clone(),
                });
            }
        }
        for (schema, state) in &self.schemas {
            if state.original.is_none() {
                changes.push(PgSchemaChange::Create {
                    namespace: namespace.to_string(),
                    schema: schema.clone(),
                    creator: state.creator.clone(),
                    domain: state.domain.clone(),
                    comment: state.comment.clone(),
                    if_not_exists: state.if_not_exists,
                });
                continue;
            }
            if state.owner_changed {
                changes.push(PgSchemaChange::SetOwner {
                    namespace: namespace.to_string(),
                    schema: schema.clone(),
                    creator: state.creator.clone(),
                });
            }
            if state.comment_changed {
                changes.push(PgSchemaChange::SetComment {
                    namespace: namespace.to_string(),
                    schema: schema.clone(),
                    comment: state.comment.clone(),
                });
            }
        }
        changes
    }

    /// The effective definition of a table visible in this block, if the
    /// block created or altered it.
    pub(crate) fn table_info(&self, name: &str) -> Option<TableInfo> {
        self.creates
            .get(name)
            .map(|create| create.table_info.clone())
            .or_else(|| self.alters.get(name).map(|alter| alter.final_info.clone()))
    }

    /// Record a schema created by this block.
    pub(crate) fn record_schema_create(
        &mut self,
        name: &str,
        if_not_exists: bool,
        creator: String,
        domain: String,
    ) {
        if self.schemas.contains_key(name) {
            return;
        }
        self.schemas.insert(
            name.to_string(),
            PendingSchema {
                original: None,
                creator,
                domain,
                comment: None,
                owner_changed: false,
                comment_changed: false,
                if_not_exists,
            },
        );
    }

    /// Record a schema drop. A schema created by this block disappears
    /// without a metadata drop; a published schema is dropped under the name
    /// it has in metadata, even when the block renamed it first.
    pub(crate) fn record_schema_drop(&mut self, name: &str, if_exists: bool) {
        if let Some(state) = self.schemas.remove(name) {
            if let Some(original) = state.original {
                self.schema_drops
                    .insert(original, PendingSchemaDrop { if_exists });
            }
        } else {
            self.schema_drops
                .insert(name.to_string(), PendingSchemaDrop { if_exists });
        }
    }

    /// Record a rename. Published metadata keeps the original name until the
    /// commit; the state is keyed by the new name from now on.
    pub(crate) fn record_schema_rename(
        &mut self,
        old: &str,
        new: &str,
        published: SchemaEntry,
    ) {
        let state = self.schemas.remove(old).unwrap_or(PendingSchema {
            original: Some(old.to_string()),
            creator: published.creator,
            domain: published.domain,
            comment: published.comment,
            owner_changed: false,
            comment_changed: false,
            if_not_exists: false,
        });
        self.schemas.insert(new.to_string(), state);
    }

    /// Rewrite pending table and view definitions to a renamed schema.
    pub(crate) fn rename_pending_relations(&mut self, old: &str, new: &str) {
        let old_prefix = format!("{old}.");
        let new_prefix = format!("{new}.");
        for (key, create) in std::mem::take(&mut self.creates) {
            let mut create = create;
            if key.starts_with(&old_prefix) {
                create.table_info.pg_schema = new.to_string();
                let suffix = &key[old_prefix.len()..];
                self.creates.insert(format!("{new_prefix}{suffix}"), create);
            } else {
                self.creates.insert(key, create);
            }
        }
        for (key, alter) in std::mem::take(&mut self.alters) {
            let mut alter = alter;
            if key.starts_with(&old_prefix) {
                alter.expected.pg_schema = new.to_string();
                alter.final_info.pg_schema = new.to_string();
                if alter.update.pg_schema.as_deref() == Some(old) {
                    alter.update.pg_schema = Some(new.to_string());
                }
                let suffix = &key[old_prefix.len()..];
                self.alters.insert(format!("{new_prefix}{suffix}"), alter);
            } else {
                self.alters.insert(key, alter);
            }
        }
        for (key, table) in std::mem::take(&mut self.drops) {
            let mut table = table;
            if key.starts_with(&old_prefix) {
                table.pg_schema = new.to_string();
                let suffix = &key[old_prefix.len()..];
                self.drops.insert(format!("{new_prefix}{suffix}"), table);
            } else {
                self.drops.insert(key, table);
            }
        }
        for change in &mut self.views {
            match change {
                PgViewChange::Create(view) | PgViewChange::Replace(view) => {
                    if view.view_schema == old {
                        view.view_schema = new.to_string();
                    }
                }
                PgViewChange::SetSchema { new_schema, .. } => {
                    if new_schema == old {
                        *new_schema = new.to_string();
                    }
                }
                _ => {}
            }
        }
    }

    /// Move one table's staged entry to `new_key` under `new_schema`.
    ///
    /// A table created in the block keeps its create entry; a published
    /// table gains (or extends) a definition alteration carrying the new
    /// `pg_schema`. Returns the effective table info at the new location.
    pub(crate) fn move_table(
        &mut self,
        old_key: &str,
        new_key: &str,
        new_schema: &str,
        expected: TableInfo,
    ) -> TableInfo {
        if let Some(mut create) = self.creates.remove(old_key) {
            create.table_info.pg_schema = new_schema.to_string();
            let info = create.table_info.clone();
            self.creates.insert(new_key.to_string(), create);
            return info;
        }
        if let Some(mut alter) = self.alters.remove(old_key) {
            alter.update.pg_schema = Some(new_schema.to_string());
            alter.final_info.pg_schema = new_schema.to_string();
            let info = alter.final_info.clone();
            self.alters.insert(new_key.to_string(), alter);
            return info;
        }
        let update = TableDefinitionUpdate {
            pg_schema: Some(new_schema.to_string()),
            ..Default::default()
        };
        let final_info = apply_update(&expected, &update);
        self.alters.insert(
            new_key.to_string(),
            PendingAlter {
                expected,
                update,
                final_info: final_info.clone(),
            },
        );
        final_info
    }

    /// Record an owner change, materializing the published state when needed.
    pub(crate) fn record_schema_owner(
        &mut self,
        name: &str,
        creator: String,
        published: SchemaEntry,
    ) {
        let state =
            self.schemas
                .entry(name.to_string())
                .or_insert_with(|| PendingSchema {
                    original: Some(name.to_string()),
                    creator: published.creator.clone(),
                    domain: published.domain.clone(),
                    comment: published.comment.clone(),
                    owner_changed: false,
                    comment_changed: false,
                    if_not_exists: false,
                });
        if state.creator != creator {
            state.creator = creator;
            state.owner_changed = true;
        }
    }

    /// Record a comment change, materializing the published state when needed.
    pub(crate) fn record_schema_comment(
        &mut self,
        name: &str,
        comment: Option<String>,
        published: SchemaEntry,
    ) {
        let state =
            self.schemas
                .entry(name.to_string())
                .or_insert_with(|| PendingSchema {
                    original: Some(name.to_string()),
                    creator: published.creator.clone(),
                    domain: published.domain.clone(),
                    comment: published.comment.clone(),
                    owner_changed: false,
                    comment_changed: false,
                    if_not_exists: false,
                });
        if state.comment != comment {
            state.comment = comment;
            state.comment_changed = true;
        }
        self.comments_changed = true;
    }

    pub(crate) fn record_public_comment(&mut self, comment: Option<String>) {
        self.public_comment = Some(comment);
        self.comments_changed = true;
    }

    /// The final state of a schema visible in this block.
    pub(crate) fn schema_state(&self, name: &str) -> Option<&PendingSchema> {
        self.schemas.get(name)
    }

    /// Whether the block hid this schema (dropped it, or renamed it away by
    /// inserting a state under a different name).
    pub(crate) fn schema_hidden(&self, name: &str) -> bool {
        if self.schemas.contains_key(name) {
            return false;
        }
        self.schema_drops.contains_key(name)
            || self
                .schemas
                .values()
                .any(|state| state.original.as_deref() == Some(name))
    }

    pub(crate) fn public_comment(&self) -> Option<Option<String>> {
        self.public_comment.clone()
    }

    /// Remove every staged change for one view. Returns whether the block
    /// created the view, in which case dropping it needs no metadata change.
    pub(crate) fn discard_view_changes(&mut self, view_id: &str) -> bool {
        let mut created = false;
        self.views.retain(|change| {
            if view_change_id(change) != Some(view_id) {
                return true;
            }
            if matches!(change, PgViewChange::Create(_)) {
                created = true;
            }
            false
        });
        created
    }

    /// Whether the block staged no table, view or schema DDL.
    pub(crate) fn is_empty(&self) -> bool {
        self.creates.is_empty()
            && self.alters.is_empty()
            && self.drops.is_empty()
            && self.views.is_empty()
            && self.schemas.is_empty()
            && self.schema_drops.is_empty()
            && self.public_comment.is_none()
    }

    pub(crate) fn is_dropped_id(&self, table_id: &str) -> bool {
        self.discarded.contains(table_id)
            || self.drops.values().any(|table| table.table_id == table_id)
    }
}

fn view_change_id(change: &PgViewChange) -> Option<&str> {
    match change {
        PgViewChange::Create(info) | PgViewChange::Replace(info) => {
            Some(info.view_id.as_str())
        }
        PgViewChange::Rename { view_id, .. }
        | PgViewChange::SetOwner { view_id, .. }
        | PgViewChange::SetSchema { view_id, .. }
        | PgViewChange::Drop { view_id } => Some(view_id.as_str()),
    }
}

fn rename_prefix<V>(map: &mut BTreeMap<String, V>, old_prefix: &str, new_prefix: &str) {
    let keys: Vec<String> = map
        .keys()
        .filter(|key| key.starts_with(old_prefix))
        .cloned()
        .collect();
    for key in keys {
        if let Some(value) = map.remove(&key) {
            let suffix = &key[old_prefix.len()..];
            map.insert(format!("{new_prefix}{suffix}"), value);
        }
    }
}

fn rename_set(set: &mut HashSet<String>, old_prefix: &str, new_prefix: &str) {
    let keys: Vec<String> = set
        .iter()
        .filter(|key| key.starts_with(old_prefix))
        .cloned()
        .collect();
    for key in keys {
        set.remove(&key);
        let suffix = &key[old_prefix.len()..];
        set.insert(format!("{new_prefix}{suffix}"));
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
    if let Some(pg_schema) = &update.pg_schema {
        updated.pg_schema = pg_schema.clone();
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
    if later.pg_schema.is_some() {
        first.pg_schema = later.pg_schema;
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
