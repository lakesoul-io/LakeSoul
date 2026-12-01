// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Session-local temporary tables backed by local Parquet files.
//!
//! PostgreSQL temporary tables belong to one connection: another session
//! cannot see them, they do not survive a disconnect, and an unqualified name
//! resolves to a temporary table before a permanent one. LakeSoul tables are
//! persistent metadata objects, so temporary tables are kept out of
//! `table_info` entirely and registered in a connection-local `pg_temp`
//! schema instead.
//!
//! The data path uses the same Parquet files a regular table scan reads. A
//! `CREATE TEMP TABLE AS SELECT` writes the query result into a per-table
//! directory; `SELECT` lists that directory through DataFusion's listing
//! table. `DROP TABLE`, a disconnect and a rollback remove the directory.
//! Insert/update/delete are intentionally not implemented yet: the dbt
//! snapshot staging and unit-test paths only need CTAS, SELECT and DROP.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{SchemaProvider, Session};
use datafusion::common::{DataFusionError, Result};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::logical_expr::TableType;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::{DataFrame, Expr};
use parking_lot::RwLock;
use uuid::Uuid;

/// The schema temp tables are exposed under, mirroring PostgreSQL.
pub const TEMP_SCHEMA: &str = "pg_temp";

/// One connection's temporary-table catalog.
///
/// The catalog owns the connection's temp directory and removes it when the
/// last reference is dropped (normally when the session context goes away).
/// Table names are already normalized by the DDL layer.
#[derive(Debug)]
pub struct TempTableCatalog {
    root: PathBuf,
    tables: RwLock<BTreeMap<String, Arc<TempTableProvider>>>,
}

impl TempTableCatalog {
    /// Create a catalog rooted at `root`, creating the directory if needed.
    pub fn new(root: PathBuf) -> std::io::Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            tables: RwLock::new(BTreeMap::new()),
        })
    }

    /// A fresh directory for one temp table.
    pub fn allocate_dir(&self) -> std::io::Result<PathBuf> {
        let dir = self.root.join(Uuid::new_v4().to_string());
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    pub fn table_names(&self) -> Vec<String> {
        self.tables.read().keys().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.tables.read().is_empty()
    }

    pub fn get(&self, name: &str) -> Option<Arc<TempTableProvider>> {
        self.tables.read().get(name).cloned()
    }

    pub fn exists(&self, name: &str) -> bool {
        self.tables.read().contains_key(name)
    }

    /// Register `provider`, returning the previous provider of the same name
    /// if there was one.
    pub fn register(
        &self,
        name: String,
        provider: Arc<TempTableProvider>,
    ) -> Option<Arc<TempTableProvider>> {
        self.tables.write().insert(name, provider)
    }

    pub fn remove(&self, name: &str) -> Option<Arc<TempTableProvider>> {
        self.tables.write().remove(name)
    }

    /// Put a provider back after a rolled-back `DROP TABLE`.
    pub fn restore(&self, provider: Arc<TempTableProvider>) {
        self.tables
            .write()
            .insert(provider.name().to_string(), provider);
    }
}

impl Drop for TempTableCatalog {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Remove session directories left behind by a crashed server.
///
/// Only entries whose name starts with `session-` and whose modification time
/// is older than `max_age` are removed. The age bound keeps a long-running
/// session's directory (which is touched by every temp write) and another
/// server's live directory safe while still reclaiming crash leftovers.
pub fn sweep_stale_session_dirs(root: &Path, max_age: std::time::Duration) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let now = std::time::SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir()
            || !path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("session-"))
        {
            continue;
        }
        let stale = entry
            .metadata()
            .ok()
            .and_then(|metadata| metadata.modified().ok())
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age > max_age);
        if stale {
            let _ = fs::remove_dir_all(&path);
        }
    }
}

/// A session-local table over a directory of Parquet files.
#[derive(Debug)]
pub struct TempTableProvider {
    id: Uuid,
    name: String,
    dir: PathBuf,
    schema: SchemaRef,
}

impl TempTableProvider {
    pub fn new(name: String, dir: PathBuf, schema: SchemaRef) -> Self {
        Self {
            id: Uuid::new_v4(),
            name,
            dir,
            schema,
        }
    }

    /// Identity of this table generation, used to undo CREATE/DROP pairs in
    /// one transaction block.
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn parquet_files(&self) -> Vec<PathBuf> {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.is_file()
                    && path.extension().is_some_and(|extension| {
                        extension.eq_ignore_ascii_case("parquet")
                    })
            })
            .collect()
    }
}

impl Drop for TempTableProvider {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[async_trait]
impl TableProvider for TempTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.parquet_files().is_empty() {
            let schema = match projection {
                Some(projection) => Arc::new(
                    self.schema
                        .project(projection)
                        .map_err(DataFusionError::from)?,
                ),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let url = ListingTableUrl::parse(format!("{}/", self.dir.display()))?;
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet");
        let config = ListingTableConfig::new(url)
            .with_listing_options(options)
            .with_schema(Arc::clone(&self.schema));
        let table = ListingTable::try_new(config)?;
        table.scan(state, projection, filters, limit).await
    }
}

/// The connection's `pg_temp` schema.
#[derive(Debug)]
pub struct PgTempSchema {
    catalog: Arc<TempTableCatalog>,
}

impl PgTempSchema {
    pub fn new(catalog: Arc<TempTableCatalog>) -> Self {
        Self { catalog }
    }

    /// Whether the connection currently has any temporary tables.
    pub fn has_tables(&self) -> bool {
        !self.catalog.is_empty()
    }
}

#[async_trait]
impl SchemaProvider for PgTempSchema {
    fn table_names(&self) -> Vec<String> {
        self.catalog.table_names()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(self
            .catalog
            .get(name)
            .map(|provider| provider as Arc<dyn TableProvider>))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.catalog.exists(name)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        let any: &dyn std::any::Any = table.as_ref();
        let Some(provider) = any.downcast_ref::<TempTableProvider>() else {
            return Err(DataFusionError::NotImplemented(format!(
                "pg_temp only accepts temporary tables, not {name:?}"
            )));
        };
        let provider = Arc::new(TempTableProvider::new(
            name.clone(),
            provider.dir().to_path_buf(),
            provider.schema(),
        ));
        Ok(self
            .catalog
            .register(name, provider)
            .map(|provider| provider as Arc<dyn TableProvider>))
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(self
            .catalog
            .remove(name)
            .map(|provider| provider as Arc<dyn TableProvider>))
    }
}

/// Session config extension carrying the connection's temp catalog.
#[derive(Debug, Clone)]
pub struct PgTempTables(pub Arc<TempTableCatalog>);

/// Write a DataFrame's rows as Parquet files under `dir`.
pub async fn write_parquet_dir(df: DataFrame, dir: &Path) -> Result<()> {
    fs::create_dir_all(dir).map_err(|error| {
        DataFusionError::Execution(format!(
            "creating temporary table directory {}: {error}",
            dir.display()
        ))
    })?;
    df.write_parquet(
        dir.to_string_lossy().as_ref(),
        DataFrameWriteOptions::new().with_single_file_output(false),
        None,
    )
    .await?;
    Ok(())
}

/// The connection's temp catalog, when one is installed.
pub fn temp_catalog(
    context: &datafusion::prelude::SessionContext,
) -> Option<Arc<TempTableCatalog>> {
    context
        .state()
        .config()
        .get_extension::<PgTempTables>()
        .map(|tables| Arc::clone(&tables.0))
}
