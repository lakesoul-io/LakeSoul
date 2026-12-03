// SPDX-FileCopyrightText: LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

#[allow(unreachable_patterns)]
mod aws;
mod azure;
mod context;
mod handler;

use crate::aws::AWSHandler;
use crate::azure::AzureHandler;
use crate::context::S3ProxyContext;
use crate::handler::HTTPHandler;
use anyhow::anyhow;
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use bytes::Bytes;
use hickory_resolver::TokioAsyncResolver;
use http::{Method, Uri};
use lakesoul_metadata::rbac::verify_permission_by_table_path;
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClient};
use lazy_static::lazy_static;
use pingora::http::ResponseHeader;
use pingora::lb::discovery::ServiceDiscovery;
use pingora::lb::selection::{BackendIter, BackendSelection};
use pingora::lb::{Backend, Backends, Extensions};
use pingora::prelude::*;
use pingora::protocols::l4::socket::SocketAddr;
use pingora::server::ShutdownWatch;
use pingora::services::background::BackgroundService;
use pingora_prometheus::prometheus::{IntCounter, register_int_counter};
use std::collections::{BTreeSet, HashMap};
use std::fmt::Debug;
use std::net::{IpAddr, SocketAddrV4};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::log::{trace, warn};
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;
use url::Url;

lazy_static! {
    static ref REQ_COUNTER: IntCounter =
        register_int_counter!("s3proxy_request_num", "request num").unwrap();
    static ref REQ_BYTES: IntCounter =
        register_int_counter!("s3proxy_request_bytes", "request bytes").unwrap();
    static ref RES_BYTES: IntCounter =
        register_int_counter!("s3proxy_response_bytes", "response bytes").unwrap();
}

fn main() {
    let timer = tracing_subscriber::fmt::time::ChronoLocal::rfc_3339();
    match tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_timer(timer)
        .try_init()
    {
        Ok(_) => {}
        Err(e) => {
            eprintln!("Failed to set logger: {e:?}");
        }
    }
    let mut opt = Opt::default();
    if std::fs::exists("/opt/proxy_conf.yaml").unwrap() {
        info!("Use pingora config file /opt/proxy_conf.yaml");
        opt.conf = Some("/opt/proxy_conf.yaml".to_string());
    }
    let mut proxy_server = Server::new(Some(opt)).unwrap();
    proxy_server.bootstrap();

    let (user, group, verify_meta) = match (
        std::env::var("LAKESOUL_CURRENT_USER"),
        std::env::var("LAKESOUL_CURRENT_DOMAIN"),
    ) {
        (Ok(user), Ok(group)) => (user, group, true),
        _ => (String::new(), String::new(), false),
    };
    info!("pg url {:?}", std::env::var("LAKESOUL_PG_URL"));
    let common_prefix = std::env::var("LAKESOUL_COMMON_PREFIX")
        .ok()
        .map(|s| s.trim_end_matches('/').to_string());

    // first try aws
    let handler: Arc<dyn HTTPHandler + Send + Sync + 'static> =
        match AWSHandler::try_new() {
            Ok(aws) => {
                info!("Initialized AWS handler {:?}", aws);
                Arc::new(aws)
            }
            Err(e) => {
                warn!("try init aws handler failed {:?}", e);
                match AzureHandler::try_new() {
                    Ok(az) => {
                        info!("Initialized Azure handler {:?}", az);
                        Arc::new(az)
                    }
                    Err(e) => {
                        println!("Initalize azure handler failed {:?}", e);
                        std::process::exit(1);
                    }
                }
            }
        };

    let uri = Uri::from_str(handler.get_endpoint().as_str()).unwrap();
    let tls: bool = if let Some(scheme) = uri.scheme_str() {
        scheme == "https"
    } else {
        false
    };
    let host = uri.host().unwrap();
    let port = if let Some(port) = uri.port() {
        port.as_u16()
    } else if tls {
        443
    } else {
        80
    };
    info!(
        "verify rbac {}, tls {}, port {}, common_prefix {:?}",
        verify_meta, tls, port, common_prefix
    );

    let mut upstreams = LoadBalancer::from(DnsDiscovery::new(
        host,
        port,
        Arc::new(TokioAsyncResolver::tokio_from_system_conf().unwrap()),
    ));
    upstreams.health_check_frequency = Some(Duration::from_secs(600));
    upstreams.update_frequency = Some(Duration::from_secs(600));
    upstreams.parallel_health_check = true;

    let background_dns_service = background_service("dns resolver", upstreams);
    let lb = background_dns_service.task();

    let background_s3_credentials = background_service(
        "s3 credentials",
        S3ProxyHandle {
            http_handle: handler,
            metadata_client: ArcSwapOption::new(None),
            user: user.clone(),
            group,
            verify_meta,
            common_prefix,
        },
    );
    let cred = background_s3_credentials.task();

    let mut lb = http_proxy_service(
        &proxy_server.configuration,
        S3Proxy {
            lb,
            handle: cred,
            host: String::from(host),
            tls,
        },
    );
    lb.add_tcp("0.0.0.0:6188");
    proxy_server.add_service(background_dns_service);
    proxy_server.add_service(background_s3_credentials);
    proxy_server.add_service(lb);

    // add prometheus endpoint
    let mut prometheus_service_http = pingora_prometheus::prometheus_http_service();
    prometheus_service_http.add_tcp("0.0.0.0:1234");
    proxy_server.add_service(prometheus_service_http);

    proxy_server.run_forever();
}

pub struct S3Proxy {
    lb: Arc<LoadBalancer<RoundRobin>>,
    handle: Arc<S3ProxyHandle>,
    host: String,
    tls: bool,
}

pub struct S3ProxyHandle {
    pub http_handle: Arc<dyn HTTPHandler + Send + Sync + 'static>,
    metadata_client: ArcSwapOption<MetaDataClient>,
    user: String,
    group: String,
    verify_meta: bool,
    common_prefix: Option<String>,
}

fn starts_with_any(
    path: &str,
    bucket: &str,
    group: &str,
    prefixes: &'static [&str],
    common_prefix: &Option<String>,
) -> bool {
    prefixes.iter().any(|p| match common_prefix {
        None => path.starts_with(format!("s3://{}/{}/{}", bucket, p, group).as_str()),
        Some(prefix) => path.starts_with(format!("{}/{}/{}", prefix, p, group).as_str()),
    })
}

impl S3ProxyHandle {
    async fn verify_rbac(
        &self,
        headers: &RequestHeader,
        ctx: &S3ProxyContext,
    ) -> Result<(), anyhow::Error> {
        let path = parse_table_path(&headers.uri, &ctx.bucket);
        if !self.verify_meta {
            match self.common_prefix {
                Some(ref prefix) => {
                    if path.starts_with(format!("{}/warehouse", prefix).as_str()) {
                        return Err(anyhow!("Access warehouse dir is not allowed"));
                    }
                }
                None => {
                    if path.starts_with(format!("s3://{}/warehouse", ctx.bucket).as_str())
                    {
                        return Err(anyhow!("Access warehouse dir is not allowed"));
                    }
                }
            }
            Ok(())
        } else {
            let binding = self.metadata_client.load();
            if let Some(client) = binding.as_ref() {
                debug!("Parsed table path {:?}", path);
                if match self.common_prefix {
                    Some(ref prefix) => {
                        // Do not wave through paths outside the managed
                        // prefix: a bucket or parent-directory list must go
                        // through the ACL/prefix checks below. Scratch paths
                        // are still allowed under the tenant's own prefixes.
                        path.starts_with(
                            format!("{}/{}/{}", prefix, self.group, self.user).as_str(),
                        ) || path.starts_with(format!("{}/files", prefix).as_str())
                    }
                    None => {
                        path.starts_with(
                            format!("s3://{}/{}/{}", ctx.bucket, self.group, self.user)
                                .as_str(),
                        ) || path
                            .starts_with(format!("s3://{}/files", ctx.bucket).as_str())
                    }
                } || starts_with_any(
                    path.as_str(),
                    &ctx.bucket,
                    self.group.as_str(),
                    &["savepoint", "checkpoint", "resource-manager", "files"],
                    &self.common_prefix,
                ) {
                    debug!(
                        "Path is a valid predefined prefix or unchecked other dir/bucket {}, access allowed",
                        path
                    );
                    return Ok(());
                }
                // A CopyObject reads the source object with the destination
                // request's credentials. The destination path is checked
                // below; the source path needs its own read check, otherwise
                // a writer could copy another table's object into a table it
                // can read.
                if let Some(source) = headers.headers.get("x-amz-copy-source") {
                    let source = source
                        .to_str()
                        .map_err(|_| anyhow!("copy source header is not valid UTF-8"))?;
                    let source_path = copy_source_path(source, &ctx.bucket)?;
                    // Unlike the destination path, the source may name a
                    // subdirectory or file inside a table. Resolve the table
                    // directory containing it, then apply the same RLS/column
                    // direct-access fence as the S3 object path check.
                    match client
                        .table_privilege_by_prefix(
                            source_path.as_str(),
                            self.user.as_str(),
                            self.group.as_str(),
                        )
                        .await
                    {
                        Ok(Some(privilege)) if privilege.can_read() => {
                            match client
                                .direct_access_restricted_by_path(
                                    source_path.as_str(),
                                    self.user.as_str(),
                                    self.group.as_str(),
                                )
                                .await
                            {
                                Ok(Some(true)) => {
                                    return Err(anyhow!(
                                        "Copy source path {source_path} is restricted"
                                    ));
                                }
                                Ok(_) => {}
                                Err(error) => {
                                    error!(
                                        "Copy source path {} could not be checked: {error}",
                                        source_path
                                    );
                                    return Err(anyhow::Error::from(error));
                                }
                            }
                        }
                        Ok(Some(_)) => {
                            return Err(anyhow!(
                                "Copy source path {source_path} is not readable"
                            ));
                        }
                        Ok(None) => {
                            // Non-table scratch sources are allowed only
                            // under the tenant's own prefixes.
                            if !allowed_list_prefix(
                                source_path.as_str(),
                                &ctx.bucket,
                                self.group.as_str(),
                                self.user.as_str(),
                                &self.common_prefix,
                            ) {
                                return Err(anyhow!(
                                    "Copy source path {source_path} is not accessible"
                                ));
                            }
                        }
                        Err(error) => {
                            error!(
                                "Copy source path {} is not allowed to read",
                                source_path
                            );
                            return Err(anyhow::Error::from(error));
                        }
                    }
                }
                let need_write = !matches!(headers.method, Method::GET | Method::HEAD);
                match verify_permission_by_table_path(
                    self.user.as_str(),
                    self.group.as_str(),
                    path.as_str(),
                    need_write,
                    client.clone(),
                )
                .await
                {
                    Ok(_) => {}
                    Err(LakeSoulMetaDataError::NotFound(e)) => {
                        match headers.method {
                            // for GetObject but not ListObject
                            Method::GET
                                if !ctx
                                    .request_query_params
                                    .contains_key("list-type") =>
                            {
                                error!(
                                    "Path {} is not a table and is not allowed to read",
                                    path
                                );
                                return Err(anyhow::Error::from(
                                    LakeSoulMetaDataError::NotFound(e),
                                ));
                            }
                            _ => {
                                // List requests must stay inside the tenant's
                                // own prefixes. Without this a root or
                                // namespace list would enumerate every
                                // object in the bucket.
                                if headers.method == Method::GET {
                                    // A list may address a table subdirectory
                                    // that is not an exact table path. Resolve
                                    // the containing table directory; a
                                    // bucket or namespace root does not
                                    // resolve and stays subject to the tenant
                                    // prefix check below.
                                    match client
                                        .table_privilege_by_prefix(
                                            path.as_str(),
                                            self.user.as_str(),
                                            self.group.as_str(),
                                        )
                                        .await
                                    {
                                        Ok(Some(privilege)) if privilege.can_read() => {
                                            match client
                                                .direct_access_restricted_by_path(
                                                    path.as_str(),
                                                    self.user.as_str(),
                                                    self.group.as_str(),
                                                )
                                                .await
                                            {
                                                Ok(Some(true)) => {
                                                    error!(
                                                        "List path {} is restricted",
                                                        path
                                                    );
                                                    return Err(anyhow!(
                                                        "List path {path} is not accessible"
                                                    ));
                                                }
                                                Ok(_) => {}
                                                Err(error) => {
                                                    error!(
                                                        "List path {} could not be checked: {error}",
                                                        path
                                                    );
                                                    return Err(anyhow::Error::from(
                                                        error,
                                                    ));
                                                }
                                            }
                                        }
                                        Ok(Some(_)) => {
                                            error!("List path {} is not readable", path);
                                            return Err(anyhow!(
                                                "List path {path} is not accessible"
                                            ));
                                        }
                                        Ok(None) => {
                                            if !allowed_list_prefix(
                                                path.as_str(),
                                                &ctx.bucket,
                                                self.group.as_str(),
                                                self.user.as_str(),
                                                &self.common_prefix,
                                            ) {
                                                error!(
                                                    "List path {} is outside the tenant prefixes",
                                                    path
                                                );
                                                return Err(anyhow!(
                                                    "List path {path} is not accessible"
                                                ));
                                            }
                                        }
                                        Err(error) => {
                                            error!(
                                                "List path {} could not be checked: {error}",
                                                path
                                            );
                                            return Err(anyhow::Error::from(error));
                                        }
                                    }
                                }
                                info!(
                                    "Path {} is not a table but is allowed to modify",
                                    path
                                );
                            }
                        }
                    }
                    Err(e) => {
                        error!("Path {} is a table but is not allowed to access", path);
                        return Err(anyhow::Error::from(e));
                    }
                }
            } else {
                return Err(anyhow!("Metadata client failed to initialize"));
            }
            Ok(())
        }
    }
}

#[async_trait]
impl BackgroundService for S3ProxyHandle {
    async fn start(&self, shutdown: ShutdownWatch) {
        if self.verify_meta {
            // create metadata client
            info!("begin create metadata client");
            let metadata_client = Arc::new(
                MetaDataClient::from_env()
                    .await
                    .inspect(|_metadata_client| {
                        info!("initialized metadata client");
                    })
                    .unwrap_or_else(|e| {
                        error!("create metadata client error: {e:?}");
                        std::process::exit(1);
                    }),
            );
            self.metadata_client.store(Some(metadata_client));
        }

        // s3 credential is updated periodically
        let mut now = Instant::now();
        // run update and health check once
        let mut next_update = now;
        loop {
            if *shutdown.borrow() {
                return;
            }
            if next_update <= now {
                self.http_handle
                    .refresh_identity()
                    .await
                    .unwrap_or_else(|e| {
                        error!("refresh object store identity error: {e:?}");
                        std::process::exit(1);
                    });
                next_update = now + Duration::from_secs(60 * 45);
            }
            tokio::time::sleep_until(next_update.into()).await;
            now = Instant::now();
        }
    }
}

#[async_trait]
impl ProxyHttp for S3Proxy {
    type CTX = S3ProxyContext;

    fn new_ctx(&self) -> Self::CTX {
        S3ProxyContext::new()
    }

    async fn upstream_peer(
        &self,
        _session: &mut Session,
        _ctx: &mut Self::CTX,
    ) -> Result<Box<HttpPeer>> {
        let upstream = self
            .lb
            .select(b"", 256) // hash doesn't matter for round robin
            .unwrap();

        debug!("upstream peer is: {upstream:?}, {0}", self.tls);

        let peer = Box::new(HttpPeer::new(upstream, self.tls, self.host.clone()));
        Ok(peer)
    }

    async fn request_filter(
        &self,
        session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> Result<bool>
    where
        Self::CTX: Send + Sync,
    {
        REQ_COUNTER.inc();
        let s = format!(
            "{}{}",
            self.handle.http_handle.get_endpoint(),
            session.req_header().uri
        );
        debug!("Requesting url {:?}", s);

        // fill context
        let url = Url::parse(s.as_str())
            .map_err(|e| Error::because(InternalError, "cannot parse url", e))?;
        ctx.request_method = session.req_header().method.clone();
        ctx.request_query_params = url.query_pairs().into_owned().collect();
        ctx.require_request_body_rewrite = self
            .handle
            .http_handle
            .require_request_body_rewrite(ctx, session.req_header());
        ctx.require_response_body_rewrite = self
            .handle
            .http_handle
            .require_response_body_rewrite(ctx, session.req_header());
        debug!(
            "request_filter original header: {:?}, params: {:?}, \
            rewrite req body {}, rewrite reps body {}",
            session.req_header(),
            ctx.request_query_params,
            ctx.require_request_body_rewrite,
            ctx.require_response_body_rewrite
        );

        // retrieve bucket name from request
        let bucket;
        // we need to parse bucket name from uri component
        if let Some(path) = session
            .req_header()
            .uri
            .path()
            .split("/")
            .find(|s| !s.is_empty())
        {
            bucket = path.to_string();
        } else {
            let msg = format!(
                "Cannot determine bucket from header {:?}",
                session.req_header()
            );
            error!("{}", msg);
            session
                .respond_error_with_body(400, Bytes::from(msg))
                .await?;
            return Ok(true);
        }
        ctx.bucket = bucket;

        // verify meta permission
        if let Err(e) = self.handle.verify_rbac(session.req_header(), ctx).await {
            let msg = format!(
                "Permission denied error {:?}, uri {:?}",
                e,
                session.req_header().uri
            );
            error!("{}", msg);
            session
                .respond_error_with_body(403, Bytes::from(msg))
                .await?;
            return Ok(true);
        }

        // modify header (e.g. converting headers and params, signing)
        match self
            .handle
            .http_handle
            .handle_request_header(session, ctx)
            .await
        {
            Ok(b) => Ok(b),
            Err(e) => {
                let msg = format!(
                    "Handle object request error {:?}, header {:?}, host {:?}, bucket {:?}",
                    e,
                    session.req_header(),
                    self.host,
                    ctx.bucket
                );
                error!("{}", msg);
                session
                    .respond_error_with_body(500, Bytes::from(msg))
                    .await?;
                Ok(true)
            }
        }
    }

    async fn request_body_filter(
        &self,
        session: &mut Session,
        body: &mut Option<Bytes>,
        end_of_stream: bool,
        ctx: &mut Self::CTX,
    ) -> Result<()>
    where
        Self::CTX: Send + Sync,
    {
        if let Some(bytes) = body {
            trace!(
                "request_body_filter original body length: {}, content: {:?}",
                bytes.len(),
                bytes
            );
            REQ_BYTES.inc_by(bytes.len() as u64);

            // when we need to rewrite req body like multipart upload
            // we accumulate request buffer and replace body after end of stream
            if ctx.require_request_body_rewrite {
                ctx.request_body.extend_from_slice(bytes.as_ref());
                // clear buffer to indicate ignoring original body
                bytes.clear();
            }
        }
        if ctx.require_request_body_rewrite && end_of_stream {
            // let handler fill required body
            self.handle
                .http_handle
                .rewrite_request_body(session.req_header(), ctx, body)
                .await
                .map_err(|e| {
                    Error::because(InternalError, "handle request body error", e)
                })?;
        }
        Ok(())
    }

    async fn upstream_request_filter(
        &self,
        session: &mut Session,
        upstream_request: &mut RequestHeader,
        ctx: &mut Self::CTX,
    ) -> Result<()>
    where
        Self::CTX: Send + Sync,
    {
        self.handle
            .http_handle
            .change_upstream_header(session, upstream_request, ctx)
            .await
            .map_err(|e| Error::because(InternalError, "handle upstream header error", e))
    }

    async fn response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut ResponseHeader,
        ctx: &mut Self::CTX,
    ) -> Result<()>
    where
        Self::CTX: Send + Sync,
    {
        if upstream_response.status.as_u16() >= 400 {
            error!("Upstream returned error {:?}", upstream_response);
        }
        self.handle
            .http_handle
            .handle_response_header(ctx, upstream_response)
            .map_err(|e| {
                Error::because(InternalError, "handle response_header error", e)
            })?;
        Ok(())
    }

    fn response_body_filter(
        &self,
        session: &mut Session,
        body: &mut Option<Bytes>,
        end_of_stream: bool,
        ctx: &mut Self::CTX,
    ) -> Result<Option<Duration>>
    where
        Self::CTX: Send + Sync,
    {
        if let Some(bytes) = body {
            RES_BYTES.inc_by(bytes.len() as u64);

            // rewrite response body for list object
            if ctx.require_response_body_rewrite {
                debug!("need rewrite response, eos {}", end_of_stream);
                ctx.response_body.extend_from_slice(bytes.as_ref());
                // clear buffer to indicate ignoring original body
                bytes.clear();
            }
        }
        if ctx.require_response_body_rewrite && end_of_stream {
            debug!("begin rewrite response");
            // let handler fill required body
            self.handle
                .http_handle
                .rewrite_response_body(session.req_header(), ctx, body)
                .map_err(|e| {
                    Error::because(InternalError, "handle response body error", e)
                })?;
        }
        Ok(None)
    }
}

/// Service discovery that resolves domains to Backends with DNS lookup using `hickory_resolver` crate.
///
/// Only IPv4 addresses are used, IPv6 ignored silently.
#[derive(Debug, Clone)]
pub struct DnsDiscovery {
    /// Domain that will be resolved
    pub domain: String,
    // Port used for Backend
    pub port: u16,
    /// Resolver from `hickory_resolver`
    pub resolver: Arc<TokioAsyncResolver>,
    /// Extensions that will be set to backends
    pub extensions: Option<Extensions>,
}

impl DnsDiscovery {
    pub fn new<D: Into<String>>(
        domain: D,
        port: u16,
        resolver: Arc<TokioAsyncResolver>,
    ) -> Self {
        DnsDiscovery {
            domain: domain.into(),
            port,
            resolver,
            extensions: None,
        }
    }

    pub fn with_extensions(mut self, extensions: Extensions) -> Self {
        self.extensions = Some(extensions);
        self
    }
}

#[async_trait]
impl ServiceDiscovery for DnsDiscovery {
    async fn discover(&self) -> Result<(BTreeSet<Backend>, HashMap<u64, bool>)> {
        let records = self.resolver.lookup_ip(&self.domain).await.map_err(|err| {
            Error::create(
                Custom("DNS lookup error"),
                ErrorSource::Internal,
                Some(format!("{:?}", self).into()),
                Some(err.into()),
            )
        })?;
        info!("DNS lookup result: {records:?}");

        let result: BTreeSet<_> = records
            .iter()
            .filter_map(|ip| match ip {
                IpAddr::V4(ip) => Some(SocketAddr::Inet(std::net::SocketAddr::V4(
                    SocketAddrV4::new(ip, self.port),
                ))),
                IpAddr::V6(_) => None,
            })
            .map(|addr| Backend {
                addr,
                weight: 1,
                ext: Extensions::new(),
            })
            .collect();

        Ok((result, HashMap::new()))
    }
}

impl From<DnsDiscovery> for Backends {
    fn from(value: DnsDiscovery) -> Self {
        Backends::new(Box::new(value))
    }
}

impl<S> From<DnsDiscovery> for LoadBalancer<S>
where
    S: BackendSelection + 'static,
    S::Iter: BackendIter,
{
    fn from(value: DnsDiscovery) -> Self {
        LoadBalancer::from_backends(value.into())
    }
}

fn assemble_table_path<'a, Iter>(
    split: Iter,
    bucket_name: &str,
    partition_equal: &str,
) -> String
where
    Iter: Iterator<Item = &'a str>,
{
    let mut path = String::with_capacity(256);
    path.push_str("s3://");
    path.push_str(bucket_name);
    split
        .take_while(|s| {
            !(s.ends_with(".parquet")
                || s.ends_with(".vortex")
                || s.starts_with("compactdir")
                || s.starts_with("compact_")
                || s.contains(partition_equal))
        })
        .for_each(|s| {
            path.push('/');
            path.push_str(s);
        });
    path
}

fn parse_table_path_from_query(query: &str, bucket_name: &str) -> String {
    let query_parts_iter = query.split("&");
    for query_part in query_parts_iter {
        let mut query_part_iter = query_part.split("=");
        if let Some(key) = query_part_iter.next()
            && key == "prefix"
            && let Some(value) = query_part_iter.next()
        {
            return assemble_table_path(
                value.split("%2F").filter(|s| !s.is_empty()),
                bucket_name,
                "%3D",
            );
        }
    }
    format!("s3://{}", bucket_name)
}

fn parse_table_path(uri: &Uri, bucket: &str) -> String {
    let path = uri.path();
    let mut path_parts_iter = path.split("/").filter(|s| !s.is_empty()).peekable();
    // skip bucket name because we already know it
    path_parts_iter.next().unwrap();

    let bucket_name = bucket;
    if path_parts_iter.peek().is_none() {
        // a list request without path
        // retrieve path from query string
        let query = uri.query().unwrap_or("");
        if query.is_empty() {
            format!("s3://{}/", bucket)
        } else {
            parse_table_path_from_query(query, bucket_name)
        }
    } else {
        assemble_table_path(path_parts_iter, bucket_name, "%3D")
    }
}

/// Whether a list (or a non-table copy source) stays inside a prefix the
/// tenant owns. Table prefixes are checked against the ACL separately; this
/// only covers scratch, checkpoint and files directories.
fn allowed_list_prefix(
    path: &str,
    bucket: &str,
    group: &str,
    user: &str,
    common_prefix: &Option<String>,
) -> bool {
    (match common_prefix {
        Some(prefix) => {
            path.starts_with(format!("{prefix}/{group}/{user}").as_str())
                || path.starts_with(format!("{prefix}/files").as_str())
        }
        None => {
            path.starts_with(format!("s3://{bucket}/{group}/{user}").as_str())
                || path.starts_with(format!("s3://{bucket}/files").as_str())
        }
    }) || {
        starts_with_any(
            path,
            bucket,
            group,
            &["savepoint", "checkpoint", "resource-manager", "files"],
            common_prefix,
        )
    }
}

/// Turn an `x-amz-copy-source` header (`/bucket/key`, optionally
/// percent-encoded and with a query string) into the path form the ACL
/// resolver uses. A cross-bucket copy is refused: this proxy serves one
/// bucket and its metadata paths are bucket-qualified.
fn copy_source_path(source: &str, bucket: &str) -> anyhow::Result<String> {
    let path = source.split('?').next().unwrap_or(source);
    let decoded = path.replace("%2F", "/").replace("%2f", "/");
    let trimmed = decoded.trim_start_matches('/');
    let (source_bucket, key) = trimmed
        .split_once('/')
        .ok_or_else(|| anyhow!("copy source {source:?} has no object key"))?;
    if source_bucket != bucket {
        return Err(anyhow!(
            "cross-bucket copy from {source_bucket:?} to {bucket:?} is not supported"
        ));
    }
    Ok(format!("s3://{bucket}/{key}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::util::pretty::print_batches;
    use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch};
    use lakesoul_datafusion::catalog::create_io_config_builder;
    use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
    use lakesoul_datafusion::planner::LakeSoulQueryPlanner;
    use lakesoul_datafusion::ser::arrow_java::schema_to_metadata_parts;
    use lakesoul_io::session::create_session_context_with_planner;
    use lakesoul_metadata::MetaDataClientRef;
    use lakesoul_metadata_proto::entity::TableInfo;
    use rootcause::compat::anyhow1::IntoAnyhow;

    #[test]
    fn test_parse_table_path() {
        assert_eq!(
            parse_table_path(
                &Uri::from_static("/lakesoul-test-bucket/test/test.parquet"),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test"
        );

        assert_eq!(
            parse_table_path(
                &Uri::from_static("/lakesoul-test-bucket/test/default/abc/test.parquet"),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );

        assert_eq!(
            parse_table_path(
                &Uri::from_static("/lakesoul-test-bucket/test/default/abc"),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );

        assert_eq!(
            parse_table_path(
                &Uri::from_static("/lakesoul-test-bucket/test/default/abc/"),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );

        assert_eq!(
            parse_table_path(
                &Uri::from_static("/lakesoul-test-bucket/test/default/abc/test.parquet"),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );

        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket/test/default/abc/date%3D20250221/type%3D1/test.parquet"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket/test/default/abc/compact_123456/date=20250221/type=1/test.parquet"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );

        // list request parse from query
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket?list-type=2&prefix=test%2Fdefault%2Fabc%2Ftest.parquet&delimiter=%2F&encoding-type=url"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket?list-type=2&prefix=test%2Fdefault%2Fabc&delimiter=%2F&encoding-type=url"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket?list-type=2&prefix=test%2Fdefault%2Fabc%2F&delimiter=%2F&encoding-type=url"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket?list-type=2&prefix=test%2Fdefault%2Fabc%2Fdate%3D20250221%2Ftype=1%2Ftest.parquet&delimiter=%2F&encoding-type=url"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakesoul-test-bucket?list-type=2&prefix=test%2Fdefault%2Fabc%2Ftest.parquet&delimiter=%2F&encoding-type=url"
                ),
                "lakesoul-test-bucket"
            ),
            "s3://lakesoul-test-bucket/test/default/abc"
        );
        assert_eq!(
            parse_table_path(
                &Uri::from_static(
                    "/lakeinsight-bucket/lakeinsight-v1/warehouse/default/test_table/part--0001-89bb5bc9-ad96-4906-9001-1d33a06a675e-c000.vortex"
                ),
                "lakeinsight-bucket"
            ),
            "s3://lakeinsight-bucket/lakeinsight-v1/warehouse/default/test_table"
        );
    }

    async fn create_and_write_table(
        table_name: &str,
        path: &str,
        domain: &str,
        creator: &str,
        record_batch: RecordBatch,
        meta_data_client: MetaDataClientRef,
    ) -> Result<(String, String), anyhow::Error> {
        let schema = record_batch.schema();
        let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
            schema_to_metadata_parts(schema.as_ref());
        let table_id = format!("table_{}", uuid::Uuid::new_v4());
        let ti = TableInfo {
            table_id: table_id.clone(),
            table_name: table_name.to_string(),
            table_path: path.to_string(),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            properties: "{}".to_string(),
            partitions: ";".to_string(),
            domain: domain.to_string(),
            creator: creator.to_string(),
            pg_schema: "public".to_string(),
        };
        meta_data_client.create_table(ti).await?;
        let table = LakeSoulTable::for_namespace_and_name(
            "default",
            table_name,
            Some(meta_data_client.clone()),
        )
        .await
        .into_anyhow()?;
        table.execute_upsert(record_batch).await?;
        Ok((table_id, path.to_string()))
    }

    async fn drop_table(
        table_id: &str,
        path: &str,
        meta_data_client: MetaDataClientRef,
    ) -> Result<(), anyhow::Error> {
        meta_data_client
            .delete_table_by_table_id_cascade(table_id, path)
            .await?;
        Ok(())
    }

    async fn cleanup_table_for_suffix(
        suffix: &str,
        meta_data_client: MetaDataClientRef,
    ) -> Result<(), anyhow::Error> {
        let table_path = table_path_for_suffix(suffix);
        if let Some(table_path_id) = meta_data_client
            .get_table_path_id_by_table_path(table_path.as_str())
            .await?
        {
            drop_table(
                table_path_id.table_id.as_str(),
                table_path.as_str(),
                meta_data_client,
            )
            .await?;
        }
        Ok(())
    }

    fn create_batch_i32(names: Vec<&str>, values: Vec<&[i32]>) -> RecordBatch {
        let values: Vec<Arc<dyn Array>> = values
            .into_iter()
            .map(|vec| Arc::new(Int32Array::from(Vec::from(vec))) as ArrayRef)
            .collect::<Vec<ArrayRef>>();
        let iter = names
            .into_iter()
            .zip(values)
            .map(|(name, array)| (name, array, true))
            .collect::<Vec<_>>();
        RecordBatch::try_from_iter_with_nullable(iter).unwrap()
    }

    fn init_s3() {
        let timer = tracing_subscriber::fmt::time::ChronoLocal::rfc_3339();
        match tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::from_default_env())
            .with_timer(timer)
            .try_init()
        {
            Ok(_) => {}
            Err(e) => {
                eprintln!("Failed to set logger: {e:?}");
            }
        }
        unsafe {
            std::env::set_var("AWS_ENDPOINT", "http://localhost:9000");
            std::env::set_var("AWS_REGION", "us-east-1");
            std::env::set_var("AWS_ACCESS_KEY_ID", "rustfsadmin");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "rustfsadmin");
        }
    }

    fn run_server() -> std::thread::JoinHandle<()> {
        unsafe {
            std::env::set_var("LAKESOUL_CURRENT_USER", "lake-iam-001");
            std::env::set_var("LAKESOUL_CURRENT_DOMAIN", "lake-czads");
        }
        std::thread::spawn(move || {
            main();
        })
    }
    fn change_s3_to_proxy() {
        unsafe {
            std::env::set_var("AWS_ENDPOINT", "http://127.0.0.1:6188");
        }
    }

    async fn wait_for_proxy(timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if tokio::net::TcpStream::connect("127.0.0.1:6188")
                .await
                .is_ok()
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        false
    }

    fn table_name_for_suffix(suffix: &str) -> String {
        format!("test_rbac_table_{}", suffix)
    }

    fn table_path_for_suffix(suffix: &str) -> String {
        format!("s3://lakesoul-test-bucket/tmp/table_{}", suffix)
    }

    fn domain_for_suffix(suffix: &str) -> String {
        format!("lake-cz{}", suffix)
    }

    async fn create_table_and_write_suffix(
        suffix: &str,
        creator: &str,
        metadata_client: MetaDataClientRef,
    ) -> Result<(String, String), anyhow::Error> {
        let table_name = table_name_for_suffix(suffix);
        let table_path = table_path_for_suffix(suffix);
        let domain = domain_for_suffix(suffix);
        let record_batch =
            create_batch_i32(vec!["id", "data"], vec![&[1, 2, 3], &[1, 2, 3]]);
        create_and_write_table(
            table_name.as_str(),
            table_path.as_str(),
            domain.as_str(),
            creator,
            record_batch.clone(),
            metadata_client.clone(),
        )
        .await
    }

    async fn insert_table(
        suffix: &str,
        metadata_client: MetaDataClientRef,
    ) -> Result<(), anyhow::Error> {
        let table_name = table_name_for_suffix(suffix);
        let record_batch =
            create_batch_i32(vec!["id", "data"], vec![&[1, 2, 3], &[1, 2, 3]]);
        let table = LakeSoulTable::for_namespace_and_name(
            "default",
            &table_name,
            Some(metadata_client.clone()),
        )
        .await
        .into_anyhow()?;
        table.execute_upsert(record_batch).await?;
        Ok(())
    }

    async fn read_table(
        suffix: &str,
        metadata_client: MetaDataClientRef,
    ) -> Result<(), anyhow::Error> {
        let table_name = table_name_for_suffix(suffix);
        let builder = create_io_config_builder(
            metadata_client.clone(),
            Some(table_name.as_str()),
            true,
            "default",
            Default::default(),
            Default::default(),
        )
        .await
        .into_anyhow()?;
        let sess_ctx = create_session_context_with_planner(
            &mut builder.build(),
            Some(LakeSoulQueryPlanner::new_ref()),
        )?;
        let table = LakeSoulTable::for_namespace_and_name(
            "default",
            &table_name,
            Some(metadata_client.clone()),
        )
        .await
        .into_anyhow()?;
        let dataframe = table.to_dataframe(&sess_ctx).await?;
        let results = dataframe.collect().await?;
        print_batches(&results)?;
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].num_columns(), 2);
        assert_eq!(results[0].num_rows(), 3);
        assert_eq!(results[1].num_columns(), 2);
        assert_eq!(results[1].num_rows(), 3);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_s3_rbac() -> Result<(), anyhow::Error> {
        init_s3();
        let metadata_client = Arc::new(MetaDataClient::from_env().await?);

        cleanup_table_for_suffix("ads", metadata_client.clone()).await?;
        cleanup_table_for_suffix("dwd", metadata_client.clone()).await?;

        let test_result = async {
            let (ads_id, _) = create_table_and_write_suffix(
                "ads",
                "lake-iam-001",
                metadata_client.clone(),
            )
            .await?;
            let (dwd_id, _) = create_table_and_write_suffix(
                "dwd",
                "someone-else",
                metadata_client.clone(),
            )
            .await?;
            // The proxy user owns ads; dwd is a cross-domain read-only grant.
            metadata_client
                .grant_table_privilege(
                    &dwd_id,
                    "lake-czads",
                    "lake-iam-001",
                    lakesoul_metadata::acl::Privilege::Read,
                    "someone-else",
                )
                .await?;
            let _ads_id = ads_id;
            let _thread_handle = run_server();
            if !wait_for_proxy(Duration::from_secs(60)).await {
                return Err(anyhow!("s3 proxy did not become ready on 127.0.0.1:6188"));
            }
            change_s3_to_proxy();

            // The owner writes and reads its own table through the proxy.
            insert_table("ads", metadata_client.clone()).await?;
            read_table("ads", metadata_client.clone()).await?;

            // dwd is cross-domain read-only: reading works, writing is 403.
            read_table("dwd", metadata_client.clone()).await?;
            if insert_table("dwd", metadata_client.clone()).await.is_ok() {
                return Err(anyhow!(
                    "a cross-domain read-only grant must not permit writes"
                ));
            }

            Ok::<(), anyhow::Error>(())
        }
        .await;

        let mut cleanup_error = None;
        for suffix in ["ads", "dwd"] {
            if let Err(err) =
                cleanup_table_for_suffix(suffix, metadata_client.clone()).await
            {
                if test_result.is_err() {
                    eprintln!("Failed to cleanup table for suffix {suffix}: {err:?}");
                } else if cleanup_error.is_none() {
                    cleanup_error = Some(err);
                }
            }
        }

        test_result?;
        if let Some(err) = cleanup_error {
            return Err(err);
        }
        Ok(())
    }

    #[test]
    fn test_allowed_list_prefix() {
        let prefix = Some("s3://bucket/warehouse".to_string());
        assert!(allowed_list_prefix(
            "s3://bucket/warehouse/team_a/alice",
            "bucket",
            "team_a",
            "alice",
            &prefix
        ));
        assert!(allowed_list_prefix(
            "s3://bucket/warehouse/files",
            "bucket",
            "team_a",
            "alice",
            &prefix
        ));
        assert!(!allowed_list_prefix(
            "s3://bucket/warehouse/team_b/bob",
            "bucket",
            "team_a",
            "alice",
            &prefix
        ));
        assert!(!allowed_list_prefix(
            "s3://bucket/",
            "bucket",
            "team_a",
            "alice",
            &prefix
        ));
    }

    #[test]
    fn test_copy_source_path() {
        assert_eq!(
            copy_source_path("/bucket/warehouse/table/file.parquet", "bucket")
                .expect("same-bucket source"),
            "s3://bucket/warehouse/table/file.parquet"
        );
        assert_eq!(
            copy_source_path(
                "/bucket/warehouse/table%2Ffile.parquet?versionId=1",
                "bucket"
            )
            .expect("decoded source"),
            "s3://bucket/warehouse/table/file.parquet"
        );
        assert!(
            copy_source_path("/other/table/file.parquet", "bucket").is_err(),
            "a cross-bucket copy must be refused"
        );
    }
}
