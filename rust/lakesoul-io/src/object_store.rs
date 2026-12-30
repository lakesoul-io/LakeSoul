// SPDX-FileCopyrightText: 2024 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_execution::runtime_env::RuntimeEnv;
use futures::stream::BoxStream;
use object_store::{
    BackoffConfig, ClientOptions, CopyOptions, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, RetryConfig,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path as StorePath,
};
use rootcause::{bail, report};
use url::{ParseError, Url};

use crate::{
    Result,
    cache::{
        ReadThroughCache, disk_cache::DiskCache, get_lakesoul_cache,
        store_namespace::register_store_identity,
    },
    config::LakeSoulIOConfig,
    object_store_metrics::MonitoredObjectStore,
};

/// Resolved S3 backend settings shared by the store builder and cache identity.
#[derive(Clone)]
struct ResolvedS3Options {
    key: Option<String>,
    secret: Option<String>,
    region: String,
    endpoint: Option<String>,
    bucket: String,
    virtual_path_style: bool,
    skip_signature: bool,
}

fn resolve_s3_options(
    options: &std::collections::HashMap<String, String>,
) -> Result<ResolvedS3Options> {
    // ENV First
    let key = std::env::var("AWS_ACCESS_KEY_ID")
        .ok()
        .or_else(|| options.get("fs.s3a.access.key").cloned());
    let secret = std::env::var("AWS_SECRET_ACCESS_KEY")
        .ok()
        .or_else(|| options.get("fs.s3a.secret.key").cloned());
    let region = std::env::var("AWS_REGION").ok().or_else(|| {
        std::env::var("AWS_DEFAULT_REGION")
            .ok()
            .or_else(|| options.get("fs.s3a.endpoint.region").cloned())
    });
    let mut endpoint = std::env::var("AWS_ENDPOINT")
        .ok()
        .or_else(|| options.get("fs.s3a.endpoint").cloned());
    let bucket = options.get("fs.s3a.bucket").cloned();
    let virtual_path_style = options.get("fs.s3a.path.style.access").cloned();
    let virtual_path_style = virtual_path_style.is_none_or(|s| s == "true");
    if !virtual_path_style
        && let (Some(endpoint_str), Some(bucket)) = (&endpoint, &bucket)
    {
        // for host style access with endpoint defined, we need to check endpoint contains bucket name
        if !endpoint_str.contains(bucket) {
            let mut endpoint_url = Url::parse(endpoint_str.as_str())?;
            endpoint_url.set_host(Some(&*format!(
                "{}.{}",
                bucket,
                endpoint_url
                    .host_str()
                    .ok_or(report!("endpoint host missing"))?
            )))?;
            let endpoint_s = endpoint_url.to_string();
            endpoint = endpoint_s
                .strip_suffix('/')
                .map(|s| s.to_string())
                .or(Some(endpoint_s));
        }
    }

    if let Some(endpoint_str) = endpoint.as_deref() {
        validate_s3_endpoint(endpoint_str)?;
    }
    let Some(bucket) = bucket else {
        bail!("missing fs.s3a.bucket");
    };
    let skip_signature = options
        .get("fs.s3a.s3.signing-algorithm")
        .cloned()
        .is_some_and(|s| s == "NoOpSignerType")
        || (key.as_ref().is_some_and(|k| k == "noop")
            && secret.as_ref().is_some_and(|v| v == "noop"));
    Ok(ResolvedS3Options {
        key,
        secret,
        region: region.unwrap_or_else(|| "us-east-1".to_owned()),
        endpoint,
        bucket,
        virtual_path_style,
        skip_signature,
    })
}

/// Reject endpoint components that would leak credentials into the backend
/// identity/Display or silently merge distinct endpoints.  The error never
/// echoes the endpoint string.
fn validate_s3_endpoint(endpoint: &str) -> Result<()> {
    let url = Url::parse(endpoint).map_err(|_| report!("invalid S3 endpoint URL"))?;
    if !url.username().is_empty() || url.password().is_some() {
        bail!("S3 endpoint must not include userinfo credentials");
    }
    if url.query().is_some() {
        bail!("S3 endpoint must not include a query string");
    }
    if url.fragment().is_some() {
        bail!("S3 endpoint must not include a fragment");
    }
    Ok(())
}

fn build_s3_store(resolved: &ResolvedS3Options) -> Result<AmazonS3> {
    let retry_config = RetryConfig {
        // First attempt plus at most 3 retries.
        max_retries: 3,
        backoff: BackoffConfig {
            base: 2.5,
            max_backoff: Duration::from_secs(20),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut s3_store_builder = AmazonS3Builder::new()
        .with_region(resolved.region.clone())
        .with_bucket_name(resolved.bucket.clone())
        .with_retry(retry_config)
        .with_virtual_hosted_style_request(!resolved.virtual_path_style)
        .with_unsigned_payload(true)
        .with_skip_signature(resolved.skip_signature)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                // Fail a stuck request quickly instead of letting the Flink
                // task block for minutes; retries are bounded separately.
                .with_connect_timeout(Duration::from_secs(10))
                .with_pool_idle_timeout(Duration::from_secs(600))
                .with_timeout(Duration::from_secs(10)),
        )
        .with_allow_http(true);
    if let (Some(k), Some(s)) = (&resolved.key, &resolved.secret)
        && k != "noop"
        && s != "noop"
    {
        s3_store_builder = s3_store_builder
            .with_access_key_id(k)
            .with_secret_access_key(s);
    }
    if let Some(ep) = &resolved.endpoint {
        s3_store_builder = s3_store_builder.with_endpoint(ep);
    }
    Ok(s3_store_builder.build()?)
}

/// Stable backend identity for S3 cache namespaces.
///
/// Includes the resolved endpoint, effective bucket, region and addressing
/// style, and never credentials.
fn s3_backend_identity(resolved: &ResolvedS3Options) -> String {
    format!(
        "s3|bucket={}|endpoint={}|region={}|path_style={}",
        resolved.bucket,
        resolved.endpoint.as_deref().unwrap_or(""),
        resolved.region,
        resolved.virtual_path_style,
    )
}

/// An S3 store tagged with its resolved backend identity.
///
/// The Display form carries the identity through wrappers so cache namespaces
/// derived from a manually registered store still use the resolved endpoint
/// and bucket rather than only the registered URL.  Credentials are never
/// part of the identity.
#[derive(Debug)]
pub struct LakeSoulS3Store {
    inner: Arc<dyn ObjectStore>,
    identity: String,
}

impl LakeSoulS3Store {
    fn new(inner: Arc<dyn ObjectStore>, identity: String) -> Self {
        Self { inner, identity }
    }

    /// The resolved backend identity used by persistent cache namespaces.
    pub fn backend_identity(&self) -> &str {
        &self.identity
    }
}

impl std::fmt::Display for LakeSoulS3Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LakeSoulS3Store<<{}>>[{}]", self.identity, self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for LakeSoulS3Store {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Build an S3 store from `fs.s3a.*` configuration options (env-first).
///
/// Used by callers that need an object store outside a DataFusion runtime
/// (e.g. the vector-index auto build after a write).
pub fn create_s3_store_from_options(
    options: &std::collections::HashMap<String, String>,
) -> Result<LakeSoulS3Store> {
    let resolved = resolve_s3_options(options)?;
    let identity = s3_backend_identity(&resolved);
    let inner: Arc<dyn ObjectStore> = Arc::new(build_s3_store(&resolved)?);
    Ok(LakeSoulS3Store::new(inner, identity))
}

/// Raw (uncached) inner stores of registered read-through caches.
///
/// The read-through page cache is the right default for table data, but a few
/// call sites issue thousands of small, one-shot range reads where the cache's
/// per-read bookkeeping (metadata `HEAD`, page lookup, blocking local read,
/// stream assembly) costs more than the read itself.  Those call sites take the
/// inner store through [`raw_store_alias`] while every cache identity and
/// namespace keeps being derived from the cached store they were given.
///
/// Entries are weak and keyed by the cached store's allocation (the same
/// identity convention as `cache::store_namespace`), so a session's stores are
/// never pinned by this registry and a freed allocation's entry falls out on
/// the next registration.
static RAW_STORE_ALIASES: OnceLock<Mutex<HashMap<usize, Weak<dyn ObjectStore>>>> =
    OnceLock::new();

fn raw_store_aliases() -> &'static Mutex<HashMap<usize, Weak<dyn ObjectStore>>> {
    RAW_STORE_ALIASES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Register `raw` as the uncached inner store of the read-through `cached`
/// store.  Also used by tests.
pub(crate) fn register_raw_store_alias(
    cached: &Arc<dyn ObjectStore>,
    raw: &Arc<dyn ObjectStore>,
) {
    let key = Arc::as_ptr(cached) as *const () as usize;
    let mut aliases = raw_store_aliases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    aliases.retain(|_, alias| alias.strong_count() > 0);
    aliases.insert(key, Arc::downgrade(raw));
}

/// The uncached store behind a registered read-through cache.
///
/// Returns `store` itself when it was not registered (a local store, a store
/// without the cache, or a freed cache), so a call site can use the result
/// unconditionally as its IO handle.
pub fn raw_store_alias(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    let key = Arc::as_ptr(store) as *const () as usize;
    raw_store_aliases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .and_then(Weak::upgrade)
        .unwrap_or_else(|| Arc::clone(store))
}

pub fn register_s3_object_store_with_cache(
    url: &Url,
    config: &LakeSoulIOConfig,
    runtime: &RuntimeEnv,
    disk_cache: Arc<DiskCache>,
) -> Result<()> {
    let s3_store = create_s3_store_from_options(&config.object_store_options)?;
    let identity = s3_store.backend_identity().to_string();
    // Metrics cover the inner store so cache hits are not counted as remote
    // requests; cache-level counters live in `ReadThroughCache`.
    let s3_store: Arc<dyn ObjectStore> =
        Arc::new(MonitoredObjectStore::new(Arc::new(s3_store), "s3"));
    // cache size in bytes, default to 1GB
    // NOTE: all read-through stores share one process-wide stats instance so
    // that the cache metrics (reads/misses/bytes) aggregate correctly.
    // Index objects (vector segments and text splits) are immutable, read once
    // per cold shard and never revisited: caching them in the data-page cache
    // adds a HEAD plus a page-sized local write per object and duplicates the
    // dedicated shared index disk cache (`index-cache/<namespace>`).  Serve
    // them straight from the inner store; data files keep the read-through
    // cache.
    let cache_s3_store: Arc<dyn ObjectStore> = Arc::new(
        ReadThroughCache::new_with_stats(
            Arc::clone(&s3_store),
            disk_cache,
            crate::cache::get_lakesoul_cache_stats_handle(),
        )
        .with_bypass_paths(vec![
            lakesoul_common::index::IndexKind::Vector
                .directory()
                .to_string(),
            lakesoul_common::index::IndexKind::Text
                .directory()
                .to_string(),
        ]),
    );
    // The vector exact candidate reader issues many small one-shot range reads
    // per query; it takes the raw store through `raw_store_alias` instead of
    // paying the page cache's per-read bookkeeping.  Everything else keeps
    // reading through `cache_s3_store`.
    register_store_identity(&cache_s3_store, identity);
    register_raw_store_alias(&cache_s3_store, &s3_store);
    runtime.register_object_store(url, cache_s3_store);
    Ok(())
}

/// First check envs for credentials, region and endpoint.
/// Second, check fs.s3a.xxx, to keep compatible with hadoop s3a.
/// If no region is provided, default to us-east-1.
/// Bucket name would be retrieved from file names.
/// Currently only one s3 object store with one bucket is supported.
/// With a truthy `LAKESOUL_CACHE`, reads go through the process-wide data-page
/// disk cache (`LAKESOUL_CACHE_SIZE`, rooted at `<LAKESOUL_CACHE_PATH>/pages`).
pub fn register_s3_object_store(
    url: &Url,
    config: &LakeSoulIOConfig,
    runtime: &RuntimeEnv,
) -> Result<()> {
    if lakesoul_vector::cache_config::config().page_cache_enabled() {
        return register_s3_object_store_with_cache(
            url,
            config,
            runtime,
            get_lakesoul_cache(),
        );
    }
    let s3_store = create_s3_store_from_options(&config.object_store_options)?;
    let identity = s3_store.backend_identity().to_string();
    let s3_store: Arc<dyn ObjectStore> =
        Arc::new(MonitoredObjectStore::new(Arc::new(s3_store), "s3"));
    register_store_identity(&s3_store, identity);
    runtime.register_object_store(url, s3_store);
    Ok(())
}

/// Registers an HDFS object store
///
/// # Arguments
///
/// * `url` - The URL of the HDFS object store
/// * `host` - The host of the HDFS object store
/// * `config` - The LakeSoulIOConfig instance
/// * `runtime` - The DataFusion RuntimeEnv instance
pub fn register_hdfs_object_store(
    _url: &Url,
    _host: &str,
    _config: &LakeSoulIOConfig,
    _runtime: &RuntimeEnv,
) -> Result<()> {
    #[cfg(not(feature = "hdfs"))]
    {
        bail!("hdfs support is not enabled");
    }
    #[cfg(feature = "hdfs")]
    {
        let hdfs = crate::hdfs::Hdfs::try_new(_host, _config.clone())?;
        let hdfs: Arc<dyn ObjectStore> =
            Arc::new(MonitoredObjectStore::new(Arc::new(hdfs), "hdfs"));
        register_store_identity(&hdfs, format!("hdfs|url={}|host={}", _url, _host));

        _runtime.register_object_store(_url, hdfs);
        Ok(())
    }
}

/// Try to register object store of this path string, and return normalized path string if
/// this path is local path style, but fs.defaultFS config exists
///
/// # Arguments
///
/// * `path` - The path to register the object store for
/// * `config` - A mutable reference to the LakeSoulIOConfig instance
/// * `runtime` - The DataFusion RuntimeEnv instance
///
/// # Returns
///
/// The normalized path string
pub fn register_object_store(
    path: &str,
    config: &mut LakeSoulIOConfig,
    runtime: &RuntimeEnv,
) -> Result<String> {
    let url = Url::parse(path);
    match url {
        Ok(url) => match url.scheme() {
            "s3" | "s3a" => {
                if runtime
                    .object_store(ObjectStoreUrl::parse(
                        &url[..url::Position::BeforePath],
                    )?)
                    .is_ok()
                {
                    return Ok(path.to_owned());
                }
                if !config.object_store_options.contains_key("fs.s3a.bucket") {
                    config.object_store_options.insert(
                        "fs.s3a.bucket".into(),
                        url.host_str().ok_or(report!("host str missing"))?.into(),
                    );
                }
                register_s3_object_store(&url, config, runtime)?;
                Ok(path.to_owned())
            }
            "hdfs" => {
                if url.has_host() {
                    if runtime
                        .object_store(ObjectStoreUrl::parse(
                            &url[..url::Position::BeforePath],
                        )?)
                        .is_ok()
                    {
                        return Ok(path.to_owned());
                    }
                    register_hdfs_object_store(
                        &url,
                        &url[url::Position::BeforeHost..url::Position::BeforePath],
                        config,
                        runtime,
                    )?;
                    Ok(path.to_owned())
                } else {
                    // defaultFS should have been registered with hdfs,
                    // and we convert hdfs://user/hadoop/file to
                    // hdfs://defaultFS/user/hadoop/file
                    let path = url.path().trim_start_matches('/');
                    let joined_path = [config.default_fs.as_str(), path].join("/");
                    Ok(joined_path)
                }
            }
            // "file" => Ok(path.to_owned()),
            "file" => Ok(path.to_owned()),
            // Support Windows drive letter paths like "c:" or "d:"
            scheme
                if scheme.len() == 1
                    && scheme.chars().next().unwrap().is_ascii_alphabetic() =>
            {
                Ok(format!("file://{}", path))
            }
            _ => bail!("FileSystem is not supported"),
        },
        Err(ParseError::RelativeUrlWithoutBase) => {
            let path = path.trim_start_matches('/');
            if config.default_fs.is_empty() {
                // local filesystem
                Ok(["file://", path].join("/"))
            } else {
                // concat default fs and path
                let joined_path = [config.default_fs.as_str(), path].join("/");
                Ok(joined_path)
            }
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[test]
    fn raw_store_alias_resolves_the_registered_inner_store() {
        let plain: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // A store that was never registered as a read-through cache is its own
        // IO handle; call sites can use the alias unconditionally.
        assert!(Arc::ptr_eq(&raw_store_alias(&plain), &plain));

        let cached: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        assert!(Arc::ptr_eq(&raw_store_alias(&cached), &cached));

        let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        register_raw_store_alias(&cached, &raw);
        assert!(Arc::ptr_eq(&raw_store_alias(&cached), &raw));
    }

    #[test]
    fn s3_backend_identity_tracks_endpoint_bucket_region_and_style() {
        let base = ResolvedS3Options {
            key: Some("access".to_string()),
            secret: Some("secret".to_string()),
            region: "us-east-1".to_string(),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            bucket: "bucket-a".to_string(),
            virtual_path_style: true,
            skip_signature: false,
        };
        let identity = s3_backend_identity(&base);
        assert!(!identity.contains("access"));
        assert!(!identity.contains("secret"));
        assert_eq!(
            identity,
            s3_backend_identity(&ResolvedS3Options {
                key: None,
                secret: None,
                ..base.clone()
            }),
            "credentials must not affect the backend identity"
        );
        assert_ne!(
            identity,
            s3_backend_identity(&ResolvedS3Options {
                endpoint: Some("http://127.0.0.1:9001".to_string()),
                ..base.clone()
            })
        );
        assert_ne!(
            identity,
            s3_backend_identity(&ResolvedS3Options {
                bucket: "bucket-b".to_string(),
                ..base.clone()
            })
        );
        assert_ne!(
            identity,
            s3_backend_identity(&ResolvedS3Options {
                virtual_path_style: false,
                ..base.clone()
            })
        );
    }

    #[test]
    fn s3_endpoint_rejects_userinfo_query_and_fragment_without_echoing_it() {
        let marker = "synthetic-secret-marker";
        for (endpoint, reason) in [
            (format!("http://user:{marker}@127.0.0.1:9000"), "userinfo"),
            (format!("http://127.0.0.1:9000/?token={marker}"), "query"),
            (format!("http://127.0.0.1:9000/#{marker}"), "fragment"),
        ] {
            let mut options = HashMap::new();
            options.insert("fs.s3a.bucket".to_string(), "bucket-a".to_string());
            options.insert("fs.s3a.endpoint".to_string(), endpoint);
            let error = match create_s3_store_from_options(&options) {
                Ok(_) => panic!("accepted unsupported S3 endpoint"),
                Err(error) => error.to_string(),
            };
            assert!(
                error.contains(reason),
                "expected {reason} rejection, got: {error}"
            );
            assert!(
                !error.contains(marker),
                "endpoint secret leaked in error: {error}"
            );
        }
    }

    #[test]
    fn identified_s3_store_keeps_backend_identity_across_instances() {
        use crate::cache::store_namespace::store_cache_namespace_identified;

        let mut options = HashMap::new();
        options.insert("fs.s3a.bucket".to_string(), "bucket-a".to_string());
        options.insert(
            "fs.s3a.endpoint".to_string(),
            "http://127.0.0.1:9000".to_string(),
        );
        let first: Arc<dyn ObjectStore> =
            Arc::new(create_s3_store_from_options(&options).unwrap());
        let second: Arc<dyn ObjectStore> =
            Arc::new(create_s3_store_from_options(&options).unwrap());
        assert_eq!(
            store_cache_namespace_identified(&first).token(),
            store_cache_namespace_identified(&second).token()
        );

        let mut other_options = options.clone();
        other_options.insert("fs.s3a.bucket".to_string(), "bucket-b".to_string());
        let other: Arc<dyn ObjectStore> =
            Arc::new(create_s3_store_from_options(&other_options).unwrap());
        assert_ne!(
            store_cache_namespace_identified(&first).token(),
            store_cache_namespace_identified(&other).token()
        );
    }

    #[test]
    fn raw_store_alias_does_not_pin_the_inner_store() {
        let cached: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        {
            let raw: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            register_raw_store_alias(&cached, &raw);
            assert!(Arc::ptr_eq(&raw_store_alias(&cached), &raw));
        }
        // The registry holds weak references only: once the cache (its owner)
        // drops the inner store, the lookup falls back to the cached store
        // instead of keeping memory alive.
        assert!(Arc::ptr_eq(&raw_store_alias(&cached), &cached));
    }
}
