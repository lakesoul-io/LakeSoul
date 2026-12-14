// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL schema ownership and comments.
//!
//! `pg.schemas` stores the owner, domain and comment of every custom schema;
//! `public` is implicit and takes its comment from `namespace.comment`. The
//! catalog keeps a session-local copy so `pg_description`, psql's `\dn+` and
//! the DDL permission checks do not hit metadata per row. An open transaction
//! block overlays its staged creates, renames, owner changes and comments.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use datafusion::prelude::SessionContext;
use lakesoul_metadata::{MetaDataClientRef, PgSchemaInfo};
use parking_lot::RwLock;

use crate::catalog::PUBLIC_SCHEMA;

/// One schema's owner, domain and comment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SchemaEntry {
    pub(crate) creator: String,
    pub(crate) domain: String,
    pub(crate) comment: Option<String>,
}

impl SchemaEntry {
    fn from_info(info: &PgSchemaInfo) -> Self {
        Self {
            creator: info.creator.clone(),
            domain: info.domain.clone(),
            comment: info.comment.clone(),
        }
    }

    pub(crate) fn is_public(&self) -> bool {
        matches!(self.domain.as_str(), "public" | "lake-public")
    }
}

/// Session-local schema metadata.
#[derive(Debug)]
pub(crate) struct SchemaCatalog {
    client: MetaDataClientRef,
    database: String,
    context: RwLock<Weak<SessionContext>>,
    published: RwLock<BTreeMap<String, SchemaEntry>>,
    transaction: crate::transaction::SharedTransaction,
}

impl SchemaCatalog {
    pub(crate) fn new(
        client: MetaDataClientRef,
        database: impl Into<String>,
        transaction: crate::transaction::SharedTransaction,
    ) -> Self {
        Self {
            client,
            database: database.into(),
            context: RwLock::new(Weak::new()),
            published: RwLock::new(BTreeMap::new()),
            transaction,
        }
    }

    pub(crate) fn attach_context(&self, context: &Arc<SessionContext>) {
        *self.context.write() = Arc::downgrade(context);
    }

    /// Reload every schema and the implicit `public` entry.
    pub(crate) async fn refresh(&self) -> lakesoul_metadata::Result<()> {
        let infos = self.client.list_pg_schema_infos(&self.database).await?;
        let namespace = self
            .client
            .get_namespace_by_namespace(&self.database)
            .await?;
        let mut entries = BTreeMap::new();
        for info in &infos {
            entries.insert(info.schema.clone(), SchemaEntry::from_info(info));
        }
        if let Some(namespace) = namespace {
            entries.insert(
                PUBLIC_SCHEMA.to_string(),
                SchemaEntry {
                    creator: namespace.creator,
                    domain: namespace.domain,
                    comment: (!namespace.comment.is_empty()).then_some(namespace.comment),
                },
            );
        }
        *self.published.write() = entries;
        Ok(())
    }

    /// The published entry, ignoring staged DDL.
    pub(crate) fn published_entry(&self, schema: &str) -> Option<SchemaEntry> {
        self.published.read().get(schema).cloned()
    }

    /// The entry visible now, including an open transaction block.
    pub(crate) fn entry(&self, schema: &str) -> Option<SchemaEntry> {
        if let Some(entry) = self.pending_entry(schema) {
            return Some(entry);
        }
        if self.transaction.lock().as_ref().is_some_and(|state| {
            state.catalog.is_schema_hidden(schema) || state.ddl.schema_hidden(schema)
        }) {
            return None;
        }
        self.published_entry(schema)
    }

    /// Whether the block has a staged opinion about this schema.
    pub(crate) fn is_pending(&self, schema: &str) -> bool {
        let block = self.transaction.lock();
        block.as_ref().is_some_and(|state| {
            state.catalog.is_schema_hidden(schema)
                || state.ddl.schema_hidden(schema)
                || state.ddl.schema_state(schema).is_some()
                || (schema == PUBLIC_SCHEMA && state.ddl.public_comment().is_some())
        })
    }

    /// The block's staged entry, if it has one.
    pub(crate) fn pending_entry(&self, schema: &str) -> Option<SchemaEntry> {
        let block = self.transaction.lock();
        let state = block.as_ref()?;
        if state.catalog.is_schema_hidden(schema) || state.ddl.schema_hidden(schema) {
            return None;
        }
        if let Some(staged) = state.ddl.schema_state(schema) {
            return Some(SchemaEntry {
                creator: staged.creator.clone(),
                domain: staged.domain.clone(),
                comment: staged.comment.clone(),
            });
        }
        if schema == PUBLIC_SCHEMA
            && let Some(comment) = state.ddl.public_comment()
        {
            let mut entry = self.published_entry(schema).unwrap_or_default();
            entry.comment = comment;
            return Some(entry);
        }
        None
    }

    pub(crate) fn schema_comment(&self, schema: &str) -> Option<String> {
        self.entry(schema).and_then(|entry| entry.comment)
    }

    pub(crate) fn schema_owner(&self, schema: &str) -> Option<String> {
        self.entry(schema).map(|entry| entry.creator)
    }

    /// Store a newly created schema in the published map.
    pub(crate) fn upsert(&self, schema: &str, entry: SchemaEntry) {
        self.published.write().insert(schema.to_string(), entry);
    }

    /// Update one published owner.
    pub(crate) fn set_owner(&self, schema: &str, creator: String) {
        if let Some(entry) = self.published.write().get_mut(schema) {
            entry.creator = creator;
        }
    }

    /// Update one published comment.
    pub(crate) fn set_comment(&self, schema: &str, comment: Option<String>) {
        if let Some(entry) = self.published.write().get_mut(schema) {
            entry.comment = comment;
        }
    }

    /// Remove a dropped schema from the published map.
    pub(crate) fn remove(&self, schema: &str) {
        self.published.write().remove(schema);
    }
}

/// Extension handle for the session context.
#[derive(Debug, Clone)]
pub(crate) struct PgSchemaCatalog(pub(crate) Arc<SchemaCatalog>);

pub(crate) fn schema_catalog(context: &SessionContext) -> Option<Arc<SchemaCatalog>> {
    context
        .state()
        .config()
        .get_extension::<PgSchemaCatalog>()
        .map(|catalog| Arc::clone(&catalog.0))
}
