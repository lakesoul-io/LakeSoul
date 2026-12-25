// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Read-only Apache Iceberg foreign tables backed by an FS/Hadoop-style
//! warehouse layout.
//!
//! The server's `warehouse` option names a storage root (`s3://`/`s3a://` or
//! `file:///`). A foreign table's `namespace` and `table_name` locate
//! `<warehouse>/<namespace>/<table>/metadata`, where the newest metadata file
//! is discovered from `version-hint.text` or by listing the metadata
//! directory. The resolved `Table` is exposed through
//! `datafusion-distributed-iceberg`'s catalog-backed provider, whose scans are
//! distributed by the same codecs and handlers as other DataFusion distributed
//! plans.
//!
//! The table is strictly read-only: no catalog write or commit operation is
//! implemented. Storage credentials are carried into distributed scan plans as
//! Iceberg `FileIO` properties, matching the external-file FDW's trust model.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DFResult, SchemaExt};
use datafusion::datasource::TableType;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed_iceberg::IcebergCatalogTableProvider;
use futures::TryStreamExt;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg::table::{StaticTable, Table as IcebergTable};
use iceberg::{
    Catalog, CatalogBuilder, Error as IcebergError, ErrorKind as IcebergErrorKind,
    NamespaceIdent, TableIdent,
};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

const KNOWN_SERVER_OPTIONS: &[&str] = &[
    "catalog_type",
    "warehouse",
    "uri",
    "endpoint",
    "access_key_id",
    "ak",
    "secret_access_key",
    "sk",
    "session_token",
    "region",
    "virtual_host_style",
    "allow_http",
    // REST catalog options (passed through to iceberg-catalog-rest).
    "token",
    "credential",
    "rest.auth.type",
    "oauth2-server-uri",
    "scope",
    "audience",
    "resource",
    "prefix",
    "rest-page-size",
    "rest-table-cache.max-entries",
    "rest-table-cache.expire-after-write-ms",
];

const REST_SERVER_OPTIONS: &[&str] = &[
    "token",
    "credential",
    "rest.auth.type",
    "oauth2-server-uri",
    "scope",
    "audience",
    "resource",
    "prefix",
    "rest-page-size",
    "rest-table-cache.max-entries",
    "rest-table-cache.expire-after-write-ms",
];

const KNOWN_TABLE_OPTIONS: &[&str] = &["namespace", "table_name"];

/// Runtime used by Iceberg catalog/table and scan codecs.
///
/// Production callers always run inside Tokio. Synchronous unit tests that
/// only round-trip plan codecs have no current runtime; give those a small
/// process-wide fallback so codec registration stays cheap and infallible.
pub(crate) fn iceberg_runtime() -> iceberg::Runtime {
    match iceberg::Runtime::try_current() {
        Ok(runtime) => runtime,
        Err(_) => {
            static FALLBACK: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
            let runtime = FALLBACK.get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .expect("build fallback Iceberg runtime")
            });
            iceberg::Runtime::new(runtime)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WarehouseScheme {
    File,
    S3,
}

#[derive(Debug, Clone)]
struct WarehouseLocation {
    scheme: WarehouseScheme,
    /// Bucket for S3 warehouses, empty for local filesystems.
    bucket: String,
    /// Object-store key prefix without leading/trailing slashes.
    root_key: String,
    /// Absolute base URL without a trailing slash.
    base_url: String,
}

impl WarehouseLocation {
    fn parse(raw: &str) -> DFResult<Self> {
        let trimmed = raw.trim();
        let normalized = if let Some(rest) = trimmed.strip_prefix("s3a://") {
            format!("s3://{rest}")
        } else {
            trimmed.to_string()
        };
        let url = Url::parse(&normalized).map_err(|error| {
            DataFusionError::Plan(format!(
                "iceberg server warehouse {raw:?} is not a valid URL: {error}"
            ))
        })?;
        if url.query().is_some() || url.fragment().is_some() {
            return Err(DataFusionError::Plan(format!(
                "iceberg server warehouse {raw:?} must not contain a query or fragment"
            )));
        }
        let path = url.path().trim_end_matches('/');
        let path = if path.is_empty() { "" } else { path };
        if path
            .split('/')
            .any(|part| part == ".." || part == "." || part.contains('%'))
        {
            return Err(DataFusionError::Plan(format!(
                "iceberg server warehouse {raw:?} contains a non-canonical or \
                 percent-encoded path component"
            )));
        }
        match url.scheme() {
            "s3" => {
                let bucket = url
                    .host_str()
                    .filter(|bucket| !bucket.is_empty())
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "iceberg server warehouse {raw:?} has no S3 bucket"
                        ))
                    })?;
                let root_key = path.trim_matches('/').to_string();
                let base_url = if root_key.is_empty() {
                    format!("s3://{bucket}")
                } else {
                    format!("s3://{bucket}/{root_key}")
                };
                Ok(Self {
                    scheme: WarehouseScheme::S3,
                    bucket: bucket.to_string(),
                    root_key,
                    base_url,
                })
            }
            "file" => {
                if path.is_empty() || path == "/" {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg server warehouse {raw:?} must name a non-root directory"
                    )));
                }
                if !path.starts_with('/') {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg server warehouse {raw:?} must use an absolute file:/// URL"
                    )));
                }
                let root_key = path.trim_matches('/').to_string();
                Ok(Self {
                    scheme: WarehouseScheme::File,
                    bucket: String::new(),
                    base_url: format!("file://{path}"),
                    root_key,
                })
            }
            scheme => Err(DataFusionError::Plan(format!(
                "iceberg server warehouse {raw:?} uses unsupported scheme {scheme:?}; \
                 use s3://, s3a:// or file:///"
            ))),
        }
    }

    fn table_dir_key(
        &self,
        namespace: &NamespaceIdent,
        table_name: &str,
    ) -> iceberg::Result<String> {
        let mut parts = Vec::new();
        if !self.root_key.is_empty() {
            parts.push(self.root_key.clone());
        }
        for component in namespace.as_ref() {
            validate_path_component("namespace", component)?;
            parts.push(component.clone());
        }
        validate_path_component("table_name", table_name)?;
        parts.push(table_name.to_string());
        Ok(parts.join("/"))
    }

    fn table_prefix(&self, ident: &TableIdent) -> iceberg::Result<String> {
        Ok(format!(
            "{}/metadata",
            self.table_dir_key(ident.namespace(), ident.name())?
        ))
    }

    fn full_url(&self, key: &str) -> String {
        match self.scheme {
            WarehouseScheme::File => {
                format!("file:///{}", key.trim_start_matches('/'))
            }
            WarehouseScheme::S3 => {
                format!("s3://{}/{}", self.bucket, key.trim_start_matches('/'))
            }
        }
    }
}

/// Object-store S3 settings used only for metadata-directory discovery.
#[derive(Clone, Default)]
struct S3StoreOptions {
    endpoint: Option<String>,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    session_token: Option<String>,
    region: Option<String>,
    virtual_host_style: bool,
    allow_http: bool,
}

impl fmt::Debug for S3StoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3StoreOptions")
            .field("endpoint", &self.endpoint)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("region", &self.region)
            .field("virtual_host_style", &self.virtual_host_style)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

fn build_s3_store(
    bucket: &str,
    options: &S3StoreOptions,
) -> DFResult<Arc<dyn ObjectStore>> {
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(options.region.as_deref().unwrap_or("us-east-1"))
        .with_virtual_hosted_style_request(options.virtual_host_style)
        .with_allow_http(options.allow_http);
    if let Some(endpoint) = &options.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    if let Some(access_key_id) = &options.access_key_id {
        builder = builder.with_access_key_id(access_key_id);
    }
    if let Some(secret_access_key) = &options.secret_access_key {
        builder = builder.with_secret_access_key(secret_access_key);
    }
    if let Some(session_token) = &options.session_token {
        builder = builder.with_token(session_token);
    }
    let store = builder.build().map_err(|error| {
        DataFusionError::Execution(format!(
            "build iceberg metadata S3 store for bucket {bucket}: {error}"
        ))
    })?;
    Ok(Arc::new(store))
}

/// Catalog backend selected by an `iceberg_fdw` foreign server.
#[derive(Clone)]
enum IcebergCatalogMode {
    Fs {
        warehouse: WarehouseLocation,
    },
    Rest {
        uri: String,
        warehouse: Option<String>,
        props: HashMap<String, String>,
    },
}

fn is_sensitive_prop(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    key.contains("token")
        || key.contains("credential")
        || key.contains("secret")
        || key.contains("password")
        || key.contains("key")
        || key.starts_with("header.")
}

impl fmt::Debug for IcebergCatalogMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fs { warehouse } => f
                .debug_struct("Fs")
                .field("warehouse", &warehouse.base_url)
                .finish(),
            Self::Rest {
                uri,
                warehouse,
                props,
            } => {
                let props: HashMap<&str, &str> = props
                    .iter()
                    .map(|(key, value)| {
                        (
                            key.as_str(),
                            if is_sensitive_prop(key) {
                                "<redacted>"
                            } else {
                                value.as_str()
                            },
                        )
                    })
                    .collect();
                f.debug_struct("Rest")
                    .field("uri", uri)
                    .field("warehouse", warehouse)
                    .field("props", &props)
                    .finish()
            }
        }
    }
}

fn s3_iceberg_props(store_options: &S3StoreOptions) -> HashMap<String, String> {
    let mut props = HashMap::new();
    props.insert(
        "s3.region".to_string(),
        store_options
            .region
            .clone()
            .unwrap_or_else(|| "us-east-1".to_string()),
    );
    if let Some(endpoint) = &store_options.endpoint {
        props.insert("s3.endpoint".to_string(), endpoint.clone());
    }
    if let Some(access_key_id) = &store_options.access_key_id {
        props.insert("s3.access-key-id".to_string(), access_key_id.clone());
    }
    if let Some(secret_access_key) = &store_options.secret_access_key {
        props.insert(
            "s3.secret-access-key".to_string(),
            secret_access_key.clone(),
        );
    }
    if let Some(session_token) = &store_options.session_token {
        props.insert("s3.session-token".to_string(), session_token.clone());
    }
    // Iceberg's `s3.path-style-access` is the logical complement of the
    // external-file FDW's `virtual_host_style` option.
    props.insert(
        "s3.path-style-access".to_string(),
        if store_options.virtual_host_style {
            "false".to_string()
        } else {
            "true".to_string()
        },
    );
    props
}

/// Parsed options of an `iceberg_fdw` foreign server.
#[derive(Clone)]
pub struct IcebergFdwServerConfig {
    mode: IcebergCatalogMode,
    store_options: S3StoreOptions,
}

impl fmt::Debug for IcebergFdwServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergFdwServerConfig")
            .field("mode", &self.mode)
            .field("store_options", &self.store_options)
            .finish()
    }
}

impl IcebergFdwServerConfig {
    pub fn from_options(options: &BTreeMap<String, String>) -> DFResult<Self> {
        reject_unknown_server_options(options)?;
        let catalog_type = options
            .get("catalog_type")
            .map(|value| value.trim().to_ascii_lowercase())
            .unwrap_or_else(|| "fs".to_string());

        let endpoint = options.get("endpoint").cloned();
        if let Some(endpoint) = &endpoint {
            let url = Url::parse(endpoint).map_err(|error| {
                DataFusionError::Plan(format!(
                    "iceberg endpoint {endpoint:?} is not a valid URL: {error}"
                ))
            })?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(DataFusionError::Plan(format!(
                    "iceberg endpoint {endpoint:?} must use http:// or https://"
                )));
            }
            if !url.has_host() {
                return Err(DataFusionError::Plan(format!(
                    "iceberg endpoint {endpoint:?} has no host"
                )));
            }
        }
        let access_key_id = options
            .get("access_key_id")
            .or_else(|| options.get("ak"))
            .cloned();
        let secret_access_key = options
            .get("secret_access_key")
            .or_else(|| options.get("sk"))
            .cloned();
        if access_key_id.is_some() != secret_access_key.is_some() {
            return Err(DataFusionError::Plan(
                "iceberg server options must set both access_key_id and \
                 secret_access_key, or neither"
                    .to_string(),
            ));
        }
        let virtual_host_style = parse_bool_option(options, "virtual_host_style", true)?;
        let allow_http = parse_bool_option(
            options,
            "allow_http",
            endpoint
                .as_deref()
                .is_some_and(|endpoint| endpoint.starts_with("http://")),
        )?;
        let store_options = S3StoreOptions {
            endpoint,
            access_key_id,
            secret_access_key,
            session_token: options.get("session_token").cloned(),
            region: options.get("region").cloned(),
            virtual_host_style,
            allow_http,
        };

        let mode = match catalog_type.as_str() {
            "fs" => {
                if options.contains_key("uri") {
                    return Err(DataFusionError::Plan(
                        "iceberg server option 'uri' is only valid with catalog_type 'rest'"
                            .to_string(),
                    ));
                }
                if let Some(key) = options.keys().find(|key| {
                    REST_SERVER_OPTIONS.contains(&key.as_str())
                        || key.starts_with("header.")
                }) {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg server option {key:?} is only valid with catalog_type 'rest'"
                    )));
                }
                let warehouse = options.get("warehouse").ok_or_else(|| {
                    DataFusionError::Plan(
                        "iceberg server with catalog_type 'fs' requires \
                         OPTIONS (warehouse 's3://...' or 'file:///...')"
                            .to_string(),
                    )
                })?;
                IcebergCatalogMode::Fs {
                    warehouse: WarehouseLocation::parse(warehouse)?,
                }
            }
            "rest" => {
                let uri = options.get("uri").ok_or_else(|| {
                    DataFusionError::Plan(
                        "iceberg server with catalog_type 'rest' requires OPTIONS (uri 'http://...')"
                            .to_string(),
                    )
                })?;
                let parsed = Url::parse(uri).map_err(|error| {
                    DataFusionError::Plan(format!(
                        "iceberg REST catalog uri {uri:?} is not a valid URL: {error}"
                    ))
                })?;
                if !matches!(parsed.scheme(), "http" | "https") {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg REST catalog uri {uri:?} must use http:// or https://"
                    )));
                }
                if !parsed.has_host() {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg REST catalog uri {uri:?} has no host"
                    )));
                }
                if parsed.query().is_some() || parsed.fragment().is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "iceberg REST catalog uri {uri:?} must not contain a query or fragment"
                    )));
                }
                let uri = uri.trim().trim_end_matches('/').to_string();
                let warehouse = options.get("warehouse").cloned();
                if warehouse
                    .as_ref()
                    .is_some_and(|warehouse| warehouse.trim().is_empty())
                {
                    return Err(DataFusionError::Plan(
                        "iceberg REST catalog warehouse must not be empty".to_string(),
                    ));
                }
                let mut props = HashMap::new();
                props.insert("uri".to_string(), uri.clone());
                if let Some(warehouse) = &warehouse {
                    props.insert("warehouse".to_string(), warehouse.clone());
                }
                for key in REST_SERVER_OPTIONS {
                    if let Some(value) = options.get(*key) {
                        props.insert((*key).to_string(), value.clone());
                    }
                }
                for (key, value) in options {
                    if key.starts_with("header.") {
                        props.insert(key.clone(), value.clone());
                    }
                }
                props.extend(s3_iceberg_props(&store_options));
                IcebergCatalogMode::Rest {
                    uri,
                    warehouse,
                    props,
                }
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "iceberg server catalog_type {other:?} is not supported; \
                     use 'fs' or 'rest'"
                )));
            }
        };
        Ok(Self {
            mode,
            store_options,
        })
    }

    fn fs_warehouse(&self) -> DFResult<&WarehouseLocation> {
        match &self.mode {
            IcebergCatalogMode::Fs { warehouse } => Ok(warehouse),
            IcebergCatalogMode::Rest { .. } => Err(DataFusionError::Plan(
                "iceberg fs warehouse is not configured for catalog_type 'rest'"
                    .to_string(),
            )),
        }
    }

    fn object_store(&self) -> DFResult<Arc<dyn ObjectStore>> {
        let warehouse = self.fs_warehouse()?;
        match warehouse.scheme {
            WarehouseScheme::File => Ok(Arc::new(LocalFileSystem::new())),
            WarehouseScheme::S3 => build_s3_store(&warehouse.bucket, &self.store_options),
        }
    }

    fn iceberg_props(&self) -> HashMap<String, String> {
        match &self.mode {
            IcebergCatalogMode::Fs { warehouse }
                if warehouse.scheme == WarehouseScheme::S3 =>
            {
                s3_iceberg_props(&self.store_options)
            }
            IcebergCatalogMode::Rest { .. } => s3_iceberg_props(&self.store_options),
            _ => HashMap::new(),
        }
    }

    fn rest_props(&self) -> DFResult<HashMap<String, String>> {
        match &self.mode {
            IcebergCatalogMode::Rest { props, .. } => Ok(props.clone()),
            IcebergCatalogMode::Fs { .. } => Err(DataFusionError::Plan(
                "iceberg REST catalog is not configured for catalog_type 'fs'"
                    .to_string(),
            )),
        }
    }

    fn file_io(&self) -> FileIO {
        FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::new()))
            .with_props(self.iceberg_props())
            .build()
    }
}

/// Parsed options of an `iceberg_fdw` foreign table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergFdwTableSpec {
    pub namespace: NamespaceIdent,
    pub table_name: String,
}

impl IcebergFdwTableSpec {
    pub fn parse(
        options: &BTreeMap<String, String>,
        default_table_name: &str,
    ) -> DFResult<Self> {
        reject_unknown(options, KNOWN_TABLE_OPTIONS, "iceberg foreign table")?;
        let namespace = options.get("namespace").ok_or_else(|| {
            DataFusionError::Plan(
                "iceberg foreign table requires OPTIONS (namespace '...')".to_string(),
            )
        })?;
        let namespace = validate_namespace(namespace)?;
        let table_name = options
            .get("table_name")
            .cloned()
            .unwrap_or_else(|| default_table_name.to_string());
        validate_path_component("table_name", &table_name).map_err(|error| {
            DataFusionError::Plan(format!("invalid iceberg foreign table name: {error}"))
        })?;
        Ok(Self {
            namespace,
            table_name,
        })
    }
}

fn validate_namespace(namespace: &str) -> DFResult<NamespaceIdent> {
    if namespace.trim().is_empty() {
        return Err(DataFusionError::Plan(
            "iceberg foreign table namespace must not be empty".to_string(),
        ));
    }
    let parts = namespace.split('.').map(str::to_string).collect::<Vec<_>>();
    for part in &parts {
        validate_path_component("namespace", part).map_err(|error| {
            DataFusionError::Plan(format!(
                "invalid iceberg namespace {namespace:?}: {error}"
            ))
        })?;
    }
    NamespaceIdent::from_vec(parts).map_err(|error| {
        DataFusionError::Plan(format!("invalid iceberg namespace {namespace:?}: {error}"))
    })
}

fn validate_path_component(kind: &str, value: &str) -> iceberg::Result<()> {
    if value.is_empty() || matches!(value, "." | "..") {
        return Err(IcebergError::new(
            IcebergErrorKind::DataInvalid,
            format!("{kind} component {value:?} is not valid"),
        ));
    }
    if value.contains('/') || value.contains('\\') || value.chars().any(char::is_control)
    {
        return Err(IcebergError::new(
            IcebergErrorKind::DataInvalid,
            format!("{kind} component {value:?} contains an illegal path character"),
        ));
    }
    Ok(())
}

/// Read-only catalog that discovers table metadata from an FS/Hadoop layout.
#[derive(Clone)]
pub struct FsCatalog {
    warehouse: WarehouseLocation,
    store: Arc<dyn ObjectStore>,
    file_io: FileIO,
}

impl fmt::Debug for FsCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsCatalog")
            .field("warehouse", &self.warehouse.base_url)
            .finish()
    }
}

impl FsCatalog {
    pub fn new(config: &IcebergFdwServerConfig) -> DFResult<Self> {
        let warehouse = config.fs_warehouse()?.clone();
        let store = config.object_store()?;
        let file_io = config.file_io();
        Ok(Self {
            warehouse,
            store,
            file_io,
        })
    }

    async fn discover_metadata_location(
        &self,
        table_ident: &TableIdent,
    ) -> iceberg::Result<Option<String>> {
        let metadata_prefix = self.warehouse.table_prefix(table_ident)?;
        let metadata_prefix_url = self.warehouse.full_url(&metadata_prefix);

        if let Some(hint) = self.read_version_hint(&metadata_prefix).await? {
            for file_name in [
                format!("v{hint}.metadata.json"),
                format!("v{hint}.gz.metadata.json"),
            ] {
                let key = format!("{metadata_prefix}/{file_name}");
                match self.store.head(&ObjectPath::from(key.as_str())).await {
                    Ok(_) => return Ok(Some(self.warehouse.full_url(&key))),
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(error) => {
                        return Err(store_error(
                            "stat Iceberg metadata file",
                            &self.warehouse.full_url(&key),
                            error,
                        ));
                    }
                }
            }
        }

        let prefix = ObjectPath::from(metadata_prefix.as_str());
        let mut stream = self.store.list(Some(&prefix));
        let mut best: Option<(i64, object_store::ObjectMeta)> = None;
        while let Some(meta) = stream.try_next().await.map_err(|error| {
            store_error(
                "list Iceberg metadata directory",
                &metadata_prefix_url,
                error,
            )
        })? {
            let Some(name) = meta.location.filename() else {
                continue;
            };
            let Some(version) = metadata_file_version(name) else {
                continue;
            };
            let better = match &best {
                None => true,
                Some((best_version, best_meta)) => {
                    if version != *best_version {
                        version > *best_version
                    } else if meta.last_modified != best_meta.last_modified {
                        meta.last_modified > best_meta.last_modified
                    } else {
                        name > best_meta.location.filename().unwrap_or("")
                    }
                }
            };
            if better {
                best = Some((version, meta));
            }
        }
        Ok(best.map(|(_, meta)| self.warehouse.full_url(meta.location.as_ref())))
    }

    async fn read_version_hint(
        &self,
        metadata_prefix: &str,
    ) -> iceberg::Result<Option<i64>> {
        let key = format!("{metadata_prefix}/version-hint.text");
        let path = ObjectPath::from(key.as_str());
        match self.store.get(&path).await {
            Ok(result) => {
                let bytes = result.bytes().await.map_err(|error| {
                    store_error(
                        "read Iceberg version-hint.text",
                        &self.warehouse.full_url(&key),
                        error,
                    )
                })?;
                let text = String::from_utf8(bytes.to_vec()).map_err(|error| {
                    IcebergError::new(
                        IcebergErrorKind::DataInvalid,
                        format!(
                            "Iceberg version-hint.text {} is not valid UTF-8: {error}",
                            self.warehouse.full_url(&key)
                        ),
                    )
                })?;
                let text = text.trim();
                Ok(text.parse::<i64>().ok().filter(|version| *version >= 0))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(store_error(
                "read Iceberg version-hint.text",
                &self.warehouse.full_url(&key),
                error,
            )),
        }
    }
}

fn metadata_file_version(name: &str) -> Option<i64> {
    let stem = name.strip_suffix(".metadata.json")?;
    let stem = stem.strip_suffix(".gz").unwrap_or(stem);
    if let Some(rest) = stem.strip_prefix('v')
        && !rest.is_empty()
        && rest.chars().all(|c| c.is_ascii_digit())
    {
        return rest.parse::<i64>().ok();
    }
    let (version, _) = stem.split_once('-')?;
    if !version.is_empty() && version.chars().all(|c| c.is_ascii_digit()) {
        version.parse::<i64>().ok()
    } else {
        None
    }
}

fn store_error(context: &str, path: &str, error: object_store::Error) -> IcebergError {
    IcebergError::new(
        IcebergErrorKind::Unexpected,
        format!("{context} {path}: {error}"),
    )
}

#[async_trait]
impl Catalog for FsCatalog {
    async fn list_namespaces(
        &self,
        _parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        Err(read_only_error("list_namespaces"))
    }

    async fn create_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        Err(read_only_error("create_namespace"))
    }

    async fn get_namespace(
        &self,
        _namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        Err(read_only_error("get_namespace"))
    }

    async fn namespace_exists(
        &self,
        _namespace: &NamespaceIdent,
    ) -> iceberg::Result<bool> {
        Err(read_only_error("namespace_exists"))
    }

    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        Err(read_only_error("update_namespace"))
    }

    async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
        Err(read_only_error("drop_namespace"))
    }

    async fn list_tables(
        &self,
        _namespace: &NamespaceIdent,
    ) -> iceberg::Result<Vec<TableIdent>> {
        Err(read_only_error("list_tables"))
    }

    async fn create_table(
        &self,
        _namespace: &NamespaceIdent,
        _creation: iceberg::TableCreation,
    ) -> iceberg::Result<IcebergTable> {
        Err(read_only_error("create_table"))
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<IcebergTable> {
        let Some(metadata_location) = self.discover_metadata_location(table).await?
        else {
            let prefix = self.warehouse.table_prefix(table)?;
            return Err(IcebergError::new(
                IcebergErrorKind::TableNotFound,
                format!(
                    "Iceberg table {table} has no metadata file under {}",
                    self.warehouse.full_url(&prefix)
                ),
            ));
        };
        let table = StaticTable::from_metadata_file(
            &metadata_location,
            table.clone(),
            self.file_io.clone(),
        )
        .await?;
        Ok(table.into_table())
    }

    async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        Err(read_only_error("drop_table"))
    }

    async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        Err(read_only_error("purge_table"))
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        match self.discover_metadata_location(table).await {
            Ok(location) => Ok(location.is_some()),
            Err(error) if error.kind() == IcebergErrorKind::TableNotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn rename_table(
        &self,
        _src: &TableIdent,
        _dest: &TableIdent,
    ) -> iceberg::Result<()> {
        Err(read_only_error("rename_table"))
    }

    async fn register_table(
        &self,
        _table: &TableIdent,
        _metadata_location: String,
    ) -> iceberg::Result<IcebergTable> {
        Err(read_only_error("register_table"))
    }

    async fn update_table(
        &self,
        _commit: iceberg::TableCommit,
    ) -> iceberg::Result<IcebergTable> {
        Err(read_only_error("update_table"))
    }
}

fn read_only_error(operation: &str) -> IcebergError {
    IcebergError::new(
        IcebergErrorKind::FeatureUnsupported,
        format!("iceberg_fdw catalog is read-only: {operation} is not supported"),
    )
}

/// Read-only `TableProvider` wrapper around the distributed Iceberg provider.
#[derive(Debug)]
pub struct IcebergFdwTableProvider {
    inner: IcebergCatalogTableProvider,
    label: String,
    table_path: Option<String>,
}

impl IcebergFdwTableProvider {
    pub fn new(
        inner: IcebergCatalogTableProvider,
        label: String,
        table_path: Option<String>,
    ) -> Self {
        Self {
            inner,
            label,
            table_path,
        }
    }

    pub fn inner_provider(&self) -> &IcebergCatalogTableProvider {
        &self.inner
    }

    /// Full URL of the Iceberg table directory, when it is derived from an FS
    /// warehouse layout. REST catalogs choose locations server-side.
    pub fn path(&self) -> Option<&str> {
        self.table_path.as_deref()
    }
}

#[async_trait]
impl TableProvider for IcebergFdwTableProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        _input: Arc<dyn ExecutionPlan>,
        _op: InsertOp,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::NotImplemented(format!(
            "iceberg foreign table {} is read-only; INSERT is not supported",
            self.label
        )))
    }
}

/// Full URL of the table directory an `iceberg_fdw` table resolves to.
///
/// FS warehouses derive the path from the layout, so the endpoint's path-based
/// ACL check can run before exposing the table. REST catalogs choose locations
/// server-side, so they return `None`.
pub fn iceberg_table_location(
    server_options: &BTreeMap<String, String>,
    table_options: &BTreeMap<String, String>,
    default_table_name: &str,
) -> DFResult<Option<String>> {
    let config = IcebergFdwServerConfig::from_options(server_options)?;
    let spec = IcebergFdwTableSpec::parse(table_options, default_table_name)?;
    match &config.mode {
        IcebergCatalogMode::Fs { warehouse } => {
            let key = warehouse
                .table_dir_key(&spec.namespace, &spec.table_name)
                .map_err(|error| {
                    DataFusionError::Plan(format!(
                        "invalid iceberg foreign table location for {}: {error}",
                        spec.table_name
                    ))
                })?;
            Ok(Some(warehouse.full_url(&key)))
        }
        IcebergCatalogMode::Rest { .. } => Ok(None),
    }
}

/// Construct an `iceberg_fdw` table provider from the foreign server/table
/// definitions and the declared foreign-table schema.
pub async fn iceberg_table_provider(
    server_options: &BTreeMap<String, String>,
    table_options: &BTreeMap<String, String>,
    declared_schema: SchemaRef,
    default_table_name: &str,
) -> DFResult<Arc<dyn TableProvider>> {
    let config = IcebergFdwServerConfig::from_options(server_options)?;
    let spec = IcebergFdwTableSpec::parse(table_options, default_table_name)?;
    let label = format!("{}.{}", spec.namespace, spec.table_name);
    let table_path =
        iceberg_table_location(server_options, table_options, default_table_name)?;
    let catalog: Arc<dyn Catalog> = match &config.mode {
        IcebergCatalogMode::Fs { .. } => Arc::new(FsCatalog::new(&config)?),
        IcebergCatalogMode::Rest { .. } => {
            let props = config.rest_props()?;
            let catalog = RestCatalogBuilder::default()
                .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
                .with_runtime(iceberg_runtime())
                .load("iceberg_fdw", props)
                .await
                .map_err(|error| {
                    DataFusionError::Execution(format!(
                        "load iceberg REST catalog for foreign table {label}: {error}"
                    ))
                })?;
            Arc::new(catalog)
        }
    };
    let provider = IcebergCatalogTableProvider::try_new(
        catalog,
        spec.namespace,
        spec.table_name,
        iceberg_runtime(),
    )
    .await?;
    validate_declared_schema(&label, &declared_schema, &provider.schema())?;
    Ok(Arc::new(IcebergFdwTableProvider::new(
        provider, label, table_path,
    )))
}

fn validate_declared_schema(
    label: &str,
    declared: &SchemaRef,
    actual: &SchemaRef,
) -> DFResult<()> {
    if declared.equivalent_names_and_types(actual.as_ref()) {
        return Ok(());
    }
    let describe = |schema: &SchemaRef| {
        schema
            .fields()
            .iter()
            .map(|field| format!("{} {}", field.name(), field.data_type()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(DataFusionError::Plan(format!(
        "iceberg foreign table {label} declared schema does not match the Iceberg table schema: \
         declared [{}], Iceberg [{}]",
        describe(declared),
        describe(actual)
    )))
}

fn parse_bool_option(
    options: &BTreeMap<String, String>,
    name: &str,
    default: bool,
) -> DFResult<bool> {
    match options.get(name) {
        Some(value) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "on" | "yes" => Ok(true),
            "false" | "0" | "off" | "no" => Ok(false),
            _ => Err(DataFusionError::Plan(format!(
                "iceberg option {name:?} must be a boolean, got {value:?}"
            ))),
        },
        None => Ok(default),
    }
}

fn reject_unknown_server_options(options: &BTreeMap<String, String>) -> DFResult<()> {
    for key in options.keys() {
        if key.starts_with("header.") {
            continue;
        }
        if !KNOWN_SERVER_OPTIONS
            .iter()
            .any(|known| known.eq_ignore_ascii_case(key))
        {
            return Err(DataFusionError::Plan(format!(
                "unknown iceberg server option {key:?}; supported options: {} (plus header.*)",
                KNOWN_SERVER_OPTIONS.join(", ")
            )));
        }
    }
    Ok(())
}

fn reject_unknown(
    options: &BTreeMap<String, String>,
    known: &[&str],
    object: &str,
) -> DFResult<()> {
    for key in options.keys() {
        if !known.iter().any(|known| known.eq_ignore_ascii_case(key)) {
            return Err(DataFusionError::Plan(format!(
                "unknown {object} option {key:?}; supported options: {}",
                known.join(", ")
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use iceberg::io::FileIO;
    use iceberg::puffin::{
        Blob, CompressionCodec, DELETION_VECTOR_V1, PuffinReader, PuffinWriter,
    };
    use iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH,
        ManifestListWriter, ManifestWriterBuilder, NestedField, Operation, PartitionSpec,
        PrimitiveType, Schema as IcebergSchema, Snapshot, SnapshotReference,
        SnapshotRetention, SortOrder, Struct, Summary, TableMetadataBuilder, Type,
    };

    fn frame_dv_blob(vector: &[u8]) -> Vec<u8> {
        const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
        let body_len = MAGIC.len() + vector.len();
        let mut blob = Vec::with_capacity(4 + body_len + 4);
        blob.extend_from_slice(&(body_len as u32).to_be_bytes());
        blob.extend_from_slice(&MAGIC);
        blob.extend_from_slice(vector);
        let crc = crc32fast::hash(&blob[4..]);
        blob.extend_from_slice(&crc.to_be_bytes());
        blob
    }

    /// Writes a v3 Iceberg table at `<warehouse>/db/orders` with one Parquet data
    /// file containing ids 1..=5 and a Puffin deletion vector removing positions
    /// 1 and 3 (ids 2 and 4).
    pub(crate) async fn write_v3_deletion_vector_table(warehouse: &Path) {
        let table_dir = warehouse.join("db").join("orders");
        let data_dir = table_dir.join("data");
        let metadata_dir = table_dir.join("metadata");
        fs::create_dir_all(&data_dir).unwrap();
        fs::create_dir_all(&metadata_dir).unwrap();

        let table_url = format!("file://{}", table_dir.display());
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let arrow_schema =
            Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());

        let data_file_path = data_dir.join("data.parquet");
        let data_url = format!("file://{}", data_file_path.display());
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef],
        )
        .unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            fs::File::create(&data_file_path).unwrap(),
            Arc::clone(&arrow_schema),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let data_size = fs::metadata(&data_file_path).unwrap().len();

        let file_io = FileIO::new_with_fs();
        let dv_path = data_dir.join("deletes.puffin");
        let dv_url = format!("file://{}", dv_path.display());
        let mut bitmap = roaring::RoaringTreemap::new();
        for pos in [1u64, 3u64] {
            bitmap.insert(pos);
        }
        let mut vector = Vec::new();
        bitmap.serialize_into(&mut vector).unwrap();
        let dv_blob = frame_dv_blob(&vector);
        let output = file_io.new_output(&dv_url).unwrap();
        let mut puffin_writer = PuffinWriter::new(&output, HashMap::new(), false)
            .await
            .unwrap();
        let blob = Blob::builder()
            .r#type(DELETION_VECTOR_V1.to_string())
            .fields(vec![1])
            .snapshot_id(1)
            .sequence_number(1)
            .data(dv_blob)
            .properties(HashMap::new())
            .build();
        puffin_writer
            .add(blob, CompressionCodec::None)
            .await
            .unwrap();
        let dv_file_metadata = puffin_writer.close().await.unwrap();
        let dv_size = dv_file_metadata.size;
        let input = file_io.new_input(&dv_url).unwrap();
        let puffin_reader = PuffinReader::new(input).await.unwrap();
        let blob_metadata = puffin_reader
            .file_metadata()
            .await
            .unwrap()
            .blobs()
            .first()
            .expect("puffin file has one blob")
            .clone();
        let offset = blob_metadata.offset() as i64;
        let length = blob_metadata.length() as i64;

        let schema_ref = Arc::new(schema.clone());
        let partition_spec = PartitionSpec::unpartition_spec();
        let data_manifest_url = format!("{table_url}/metadata/data-manifest.avro");
        let mut data_manifest_writer = ManifestWriterBuilder::new(
            file_io.new_output(&data_manifest_url).unwrap(),
            Some(1),
            Arc::clone(&schema_ref),
            partition_spec.clone(),
        )
        .build_v3_data();
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(data_url.clone())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(5)
            .file_size_in_bytes(data_size)
            .partition_spec_id(0)
            .build()
            .unwrap();
        data_manifest_writer.add_file(data_file, 1).unwrap();
        let data_manifest = data_manifest_writer.write_manifest_file().await.unwrap();

        let dv_manifest_url = format!("{table_url}/metadata/dv-manifest.avro");
        let mut dv_manifest_writer = ManifestWriterBuilder::new(
            file_io.new_output(&dv_manifest_url).unwrap(),
            Some(1),
            Arc::clone(&schema_ref),
            partition_spec,
        )
        .build_v3_deletes();
        let dv_data_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(dv_url.clone())
            .file_format(DataFileFormat::Puffin)
            .partition(Struct::empty())
            .record_count(2)
            .file_size_in_bytes(dv_size)
            .partition_spec_id(0)
            .referenced_data_file(Some(data_url))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(length))
            .build()
            .unwrap();
        dv_manifest_writer.add_file(dv_data_file, 1).unwrap();
        let dv_manifest = dv_manifest_writer.write_manifest_file().await.unwrap();

        let manifest_list_url = format!("{table_url}/metadata/snap-1.avro");
        let manifest_list_writer = file_io
            .new_output(&manifest_list_url)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut manifest_list =
            ManifestListWriter::v3(manifest_list_writer, 1, None, 1, Some(0));
        manifest_list
            .add_manifests(vec![data_manifest, dv_manifest].into_iter())
            .unwrap();
        manifest_list.close().await.unwrap();

        let mut summary_properties = HashMap::new();
        summary_properties.insert("total-data-files".to_string(), "1".to_string());
        summary_properties.insert("total-delete-files".to_string(), "1".to_string());
        summary_properties.insert("total-records".to_string(), "5".to_string());
        summary_properties.insert("total-files-size".to_string(), data_size.to_string());
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(1_700_000_000_000)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list(manifest_list_url)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: summary_properties,
            })
            .with_row_range(0, 5)
            .build();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            table_url,
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(snapshot)
        .unwrap()
        .set_ref(
            MAIN_BRANCH,
            SnapshotReference::new(1, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let metadata_path = metadata_dir.join("v1.metadata.json");
        fs::write(metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed_iceberg::LazyIcebergDataSource;
    use datafusion_proto::physical_plan::AsExecutionPlan;
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use iceberg::spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType,
        Schema as IcebergSchema, SortOrder, TableMetadataBuilder, Type,
    };

    fn metadata_json(table_location: &str) -> Vec<u8> {
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            table_location.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        serde_json::to_vec(&metadata).unwrap()
    }

    fn declared_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn write_metadata(
        warehouse: &Path,
        namespace: &str,
        table: &str,
        file_name: &str,
    ) -> std::path::PathBuf {
        let table_dir = warehouse.join(namespace).join(table);
        let metadata_dir = table_dir.join("metadata");
        fs::create_dir_all(&metadata_dir).unwrap();
        let path = metadata_dir.join(file_name);
        let location = format!("file://{}", table_dir.display());
        fs::write(&path, metadata_json(&location)).unwrap();
        path
    }

    fn file_warehouse_options(warehouse: &Path) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("catalog_type".to_string(), "fs".to_string()),
            (
                "warehouse".to_string(),
                format!("file://{}", warehouse.display()),
            ),
        ])
    }

    #[test]
    fn server_config_validates_and_redacts_credentials() {
        let options = BTreeMap::from([
            ("catalog_type".to_string(), "fs".to_string()),
            (
                "warehouse".to_string(),
                "s3a://bucket/warehouse".to_string(),
            ),
            (
                "endpoint".to_string(),
                "https://s3.example.test".to_string(),
            ),
            ("access_key_id".to_string(), "AKIAEXAMPLE".to_string()),
            ("secret_access_key".to_string(), "SUPERSECRET".to_string()),
            ("region".to_string(), "us-west-2".to_string()),
            ("virtual_host_style".to_string(), "false".to_string()),
        ]);
        let config = IcebergFdwServerConfig::from_options(&options).unwrap();
        let debug = format!("{config:?}");
        assert!(!debug.contains("AKIAEXAMPLE"));
        assert!(!debug.contains("SUPERSECRET"));
        let props = config.iceberg_props();
        assert_eq!(
            props.get("s3.endpoint").map(String::as_str),
            Some("https://s3.example.test")
        );
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("AKIAEXAMPLE")
        );
        assert_eq!(
            props.get("s3.secret-access-key").map(String::as_str),
            Some("SUPERSECRET")
        );
        assert_eq!(
            props.get("s3.region").map(String::as_str),
            Some("us-west-2")
        );
        assert_eq!(
            props.get("s3.path-style-access").map(String::as_str),
            Some("true")
        );
        let file_io = config.file_io();
        assert_eq!(
            file_io
                .config()
                .props()
                .get("s3.access-key-id")
                .map(String::as_str),
            Some("AKIAEXAMPLE")
        );
        assert_eq!(
            file_io
                .config()
                .props()
                .get("s3.secret-access-key")
                .map(String::as_str),
            Some("SUPERSECRET")
        );

        let mut bad = options.clone();
        bad.insert(
            "warehouse".to_string(),
            "s3://bucket/warehouse%2Fescaped".to_string(),
        );
        assert!(IcebergFdwServerConfig::from_options(&bad).is_err());

        let mut bad = options;
        bad.insert("unknown".to_string(), "x".to_string());
        assert!(IcebergFdwServerConfig::from_options(&bad).is_err());

        let bad = BTreeMap::from([
            ("catalog_type".to_string(), "rest".to_string()),
            ("warehouse".to_string(), "s3://bucket/warehouse".to_string()),
        ]);
        assert!(IcebergFdwServerConfig::from_options(&bad).is_err());
    }

    #[test]
    fn table_spec_validates_namespace_and_table_name() {
        let spec = IcebergFdwTableSpec::parse(
            &BTreeMap::from([("namespace".to_string(), "a.b".to_string())]),
            "orders",
        )
        .unwrap();
        assert_eq!(
            spec.namespace.as_ref(),
            &vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(spec.table_name, "orders");

        for namespace in ["", ".", "..", "a..b", "../x", "a/b"] {
            let options =
                BTreeMap::from([("namespace".to_string(), namespace.to_string())]);
            assert!(
                IcebergFdwTableSpec::parse(&options, "orders").is_err(),
                "namespace {namespace:?} should be rejected"
            );
        }
        let options = BTreeMap::from([
            ("namespace".to_string(), "db".to_string()),
            ("table_name".to_string(), "../orders".to_string()),
        ]);
        assert!(IcebergFdwTableSpec::parse(&options, "orders").is_err());
    }

    #[tokio::test]
    async fn fs_catalog_discovers_version_hint_and_listing_metadata() {
        let dir = tempfile::tempdir().unwrap();
        write_metadata(dir.path(), "db", "orders", "v1.metadata.json");
        fs::write(
            dir.path().join("db/orders/metadata/version-hint.text"),
            "1\n",
        )
        .unwrap();
        let config =
            IcebergFdwServerConfig::from_options(&file_warehouse_options(dir.path()))
                .unwrap();
        let catalog = FsCatalog::new(&config).unwrap();
        let ident =
            TableIdent::new(NamespaceIdent::new("db".to_string()), "orders".to_string());

        let table = catalog.load_table(&ident).await.unwrap();
        assert!(
            table
                .metadata_location()
                .unwrap()
                .ends_with("v1.metadata.json")
        );

        write_metadata(dir.path(), "db", "orders", "v2.metadata.json");
        fs::write(
            dir.path().join("db/orders/metadata/version-hint.text"),
            "2\n",
        )
        .unwrap();
        let table = catalog.load_table(&ident).await.unwrap();
        assert!(
            table
                .metadata_location()
                .unwrap()
                .ends_with("v2.metadata.json")
        );

        fs::remove_file(dir.path().join("db/orders/metadata/version-hint.text")).unwrap();
        write_metadata(
            dir.path(),
            "db",
            "orders",
            "00003-00000000-0000-0000-0000-000000000000.metadata.json",
        );
        let table = catalog.load_table(&ident).await.unwrap();
        assert!(
            table
                .metadata_location()
                .unwrap()
                .ends_with("00003-00000000-0000-0000-0000-000000000000.metadata.json")
        );

        // Read-only catalog: every mutation is refused.
        let err = catalog
            .create_namespace(&ident.namespace, HashMap::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), IcebergErrorKind::FeatureUnsupported);

        let missing =
            TableIdent::new(NamespaceIdent::new("db".to_string()), "missing".to_string());
        assert!(!catalog.table_exists(&missing).await.unwrap());
        let err = catalog.load_table(&missing).await.unwrap_err();
        assert_eq!(err.kind(), IcebergErrorKind::TableNotFound);
    }

    #[tokio::test]
    async fn provider_plans_distributed_scan_and_rejects_mismatches_and_writes() {
        let dir = tempfile::tempdir().unwrap();
        write_metadata(dir.path(), "db", "orders", "v1.metadata.json");
        let table_options = BTreeMap::from([
            ("namespace".to_string(), "db".to_string()),
            ("table_name".to_string(), "orders".to_string()),
        ]);
        let provider = iceberg_table_provider(
            &file_warehouse_options(dir.path()),
            &table_options,
            declared_schema(),
            "orders",
        )
        .await
        .unwrap();

        let ctx = SessionContext::new();
        ctx.register_table("orders", Arc::clone(&provider)).unwrap();
        let df = ctx
            .sql("SELECT id, name FROM orders WHERE id > 1 LIMIT 5")
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();

        fn find_lazy(plan: &Arc<dyn ExecutionPlan>) -> bool {
            if let Some(exec) = plan.downcast_ref::<DataSourceExec>()
                && exec
                    .data_source()
                    .downcast_ref::<LazyIcebergDataSource>()
                    .is_some()
            {
                return true;
            }
            plan.children().iter().any(|child| find_lazy(child))
        }
        assert!(
            find_lazy(&plan),
            "Iceberg scan should be a distributed LazyIcebergDataSource plan: {plan:?}"
        );

        let codec = crate::distributed::codec::composed_codec();
        let proto = PhysicalPlanNode::try_from_physical_plan(Arc::clone(&plan), &codec)
            .expect("encode distributed Iceberg scan plan");
        let decoded = proto
            .try_into_physical_plan(&TaskContext::default(), &codec)
            .expect("decode distributed Iceberg scan plan");
        assert!(find_lazy(&decoded));

        let wrong_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let err = iceberg_table_provider(
            &file_warehouse_options(dir.path()),
            &table_options,
            wrong_schema,
            "orders",
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("declared schema does not match"));

        let insert = provider
            .insert_into(
                &ctx.state(),
                Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                    declared_schema(),
                )),
                InsertOp::Append,
            )
            .await
            .unwrap_err();
        assert!(insert.to_string().contains("read-only"));
    }

    #[test]
    fn rest_server_config_validates_props_and_redacts_secrets() {
        let options = BTreeMap::from([
            ("catalog_type".to_string(), "rest".to_string()),
            ("uri".to_string(), "http://iceberg-rest:8181".to_string()),
            (
                "warehouse".to_string(),
                "s3://lakehouse/warehouse".to_string(),
            ),
            ("token".to_string(), "RESTTOKENSECRET".to_string()),
            ("credential".to_string(), "client:SECRET".to_string()),
            ("rest.auth.type".to_string(), "oauth2".to_string()),
            ("prefix".to_string(), "prod".to_string()),
            ("header.x-custom".to_string(), "HEADERSECRET".to_string()),
            (
                "endpoint".to_string(),
                "https://s3.example.test".to_string(),
            ),
            ("access_key_id".to_string(), "AKIAEXAMPLE".to_string()),
            ("secret_access_key".to_string(), "SUPERSECRET".to_string()),
        ]);
        let config = IcebergFdwServerConfig::from_options(&options).unwrap();
        let debug = format!("{config:?}");
        for secret in [
            "RESTTOKENSECRET",
            "client:SECRET",
            "HEADERSECRET",
            "AKIAEXAMPLE",
            "SUPERSECRET",
        ] {
            assert!(!debug.contains(secret), "debug leaked {secret}: {debug}");
        }
        let props = config.rest_props().unwrap();
        assert_eq!(
            props.get("uri").map(String::as_str),
            Some("http://iceberg-rest:8181")
        );
        assert_eq!(
            props.get("warehouse").map(String::as_str),
            Some("s3://lakehouse/warehouse")
        );
        assert_eq!(
            props.get("token").map(String::as_str),
            Some("RESTTOKENSECRET")
        );
        assert_eq!(
            props.get("rest.auth.type").map(String::as_str),
            Some("oauth2")
        );
        assert_eq!(props.get("prefix").map(String::as_str), Some("prod"));
        assert_eq!(
            props.get("header.x-custom").map(String::as_str),
            Some("HEADERSECRET")
        );
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("AKIAEXAMPLE")
        );
        assert_eq!(
            props.get("s3.secret-access-key").map(String::as_str),
            Some("SUPERSECRET")
        );
        let table_options = BTreeMap::from([("namespace".to_string(), "db".to_string())]);
        assert!(
            iceberg_table_location(&options, &table_options, "orders")
                .unwrap()
                .is_none(),
            "REST catalog locations are server-side, not derived from a warehouse path"
        );

        let no_uri = BTreeMap::from([("catalog_type".to_string(), "rest".to_string())]);
        assert!(IcebergFdwServerConfig::from_options(&no_uri).is_err());

        let mut bad = options.clone();
        bad.insert("uri".to_string(), "ftp://iceberg-rest:8181".to_string());
        assert!(IcebergFdwServerConfig::from_options(&bad).is_err());

        let fs_with_uri = BTreeMap::from([
            ("catalog_type".to_string(), "fs".to_string()),
            ("warehouse".to_string(), "s3://bucket/warehouse".to_string()),
            ("uri".to_string(), "http://iceberg-rest:8181".to_string()),
        ]);
        assert!(IcebergFdwServerConfig::from_options(&fs_with_uri).is_err());
    }

    async fn spawn_rest_mock(
        load_body: serde_json::Value,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let load_body = load_body.to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let load_body = load_body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let request = String::from_utf8_lossy(&buf[..n]);
                    let path = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("");
                    let (status, payload) = if path.starts_with("/v1/config") {
                        ("200 OK", r#"{"defaults":{},"overrides":{}}"#.to_string())
                    } else if path.starts_with("/v1/namespaces/db/tables/orders") {
                        ("200 OK", load_body)
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn rest_provider_plans_distributed_scan() {
        let dir = tempfile::tempdir().unwrap();
        let metadata_path =
            write_metadata(dir.path(), "db", "orders", "v1.metadata.json");
        let metadata_url = format!("file://{}", metadata_path.display());
        let metadata: serde_json::Value = serde_json::from_slice(&metadata_json(
            &format!("file://{}", dir.path().join("db/orders").display()),
        ))
        .unwrap();
        let (uri, server) = spawn_rest_mock(serde_json::json!({
            "metadata-location": metadata_url,
            "metadata": metadata,
            "config": {}
        }))
        .await;
        let server_options = BTreeMap::from([
            ("catalog_type".to_string(), "rest".to_string()),
            ("uri".to_string(), uri),
            (
                "warehouse".to_string(),
                format!("file://{}", dir.path().display()),
            ),
            ("token".to_string(), "rest-secret".to_string()),
        ]);
        let table_options = BTreeMap::from([
            ("namespace".to_string(), "db".to_string()),
            ("table_name".to_string(), "orders".to_string()),
        ]);
        let provider = iceberg_table_provider(
            &server_options,
            &table_options,
            declared_schema(),
            "orders",
        )
        .await
        .unwrap();
        let iceberg = provider
            .downcast_ref::<IcebergFdwTableProvider>()
            .expect("iceberg FDW provider");
        assert!(iceberg.path().is_none());

        let ctx = SessionContext::new();
        ctx.register_table("orders", Arc::clone(&provider)).unwrap();
        let plan = ctx
            .sql("SELECT id, name FROM orders")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let codec = crate::distributed::codec::composed_codec();
        let proto = PhysicalPlanNode::try_from_physical_plan(Arc::clone(&plan), &codec)
            .expect("encode REST Iceberg scan plan");
        let decoded = proto
            .try_into_physical_plan(&TaskContext::default(), &codec)
            .expect("decode REST Iceberg scan plan");
        assert!(
            decoded
                .children()
                .iter()
                .any(|child| child.downcast_ref::<DataSourceExec>().is_some())
                || decoded.downcast_ref::<DataSourceExec>().is_some()
        );
        server.abort();
    }

    #[tokio::test]
    async fn v3_deletion_vector_filters_deleted_rows() {
        let dir = tempfile::tempdir().unwrap();
        test_support::write_v3_deletion_vector_table(dir.path()).await;
        let table_options = BTreeMap::from([
            ("namespace".to_string(), "db".to_string()),
            ("table_name".to_string(), "orders".to_string()),
        ]);
        let declared =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let provider = iceberg_table_provider(
            &file_warehouse_options(dir.path()),
            &table_options,
            declared,
            "orders",
        )
        .await
        .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("orders", provider).unwrap();
        let batches = ctx
            .sql("SELECT id FROM orders ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for batch in &batches {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            ids.extend(values.values().iter().copied());
        }
        assert_eq!(
            ids,
            vec![1, 3, 5],
            "positions 1 and 3 must be deleted by the v3 deletion vector"
        );
    }
}
