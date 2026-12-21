// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The pooled client for the postgres database.

use crate::error::Result;
use async_trait::async_trait;
use bb8_postgres::bb8::{Pool, PooledConnection, QueueStrategy};
use bb8_postgres::{PostgresConnectionManager, bb8};
use postgres_types::{ToSql, Type};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio_postgres::{Client, Config, Error, NoTls, Row, Statement, ToStatement};

pub enum QueryType {
    RW,
    RO,
}

#[cfg(feature = "test-utils")]
thread_local! {
    static TEST_QUERY_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Reset the current thread's metadata query count.
#[cfg(feature = "test-utils")]
pub fn reset_test_query_count() {
    TEST_QUERY_COUNT.with(|count| count.set(0));
}

/// Number of metadata queries issued from the current thread since the last
/// reset.
#[cfg(feature = "test-utils")]
pub fn test_query_count() -> u64 {
    TEST_QUERY_COUNT.with(|count| count.get())
}

#[cfg(feature = "test-utils")]
fn record_test_query() {
    TEST_QUERY_COUNT.with(|count| count.set(count.get() + 1));
}

#[cfg(not(feature = "test-utils"))]
fn record_test_query() {}

/// The pooled client for the postgres database.
#[derive(Clone)]
pub struct PooledClient {
    /// The pool of [`PgConnectionManager`] for the postgres database.
    pool: Pool<PgConnectionManager>,
    /// An optional pool for read-only queries
    secondary_pool: Option<Pool<PgConnectionManager>>,
    /// The statement cache for the postgres database.
    pub statement_cache: Arc<StatementCache>,
}

impl Debug for PooledClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledClient").finish()
    }
}

pub type PgConnection<'a> = PooledConnection<'a, PgConnectionManager>;

async fn create_pool(config: &str) -> Result<Pool<PgConnectionManager>> {
    trace!("try to build pooled pg client");
    let config = config.parse::<Config>()?;
    let manager = PgConnectionManager::new(config);
    let max_size = std::env::var("LAKESOUL_PG_POOL_SIZE")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(16);
    let connection_timeout = std::env::var("LAKESOUL_PG_POOL_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(10);
    let idle_timeout = std::env::var("LAKESOUL_PG_POOL_IDLE_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(300);
    let pool = Pool::builder()
        .max_size(max_size)
        .min_idle(1)
        .connection_timeout(Duration::from_secs(connection_timeout))
        .idle_timeout(Some(Duration::from_secs(idle_timeout)))
        .queue_strategy(QueueStrategy::Lifo)
        .build(manager)
        .await?;
    Ok(pool)
}

impl PooledClient {
    #[instrument(level = "trace")]
    pub async fn try_new(
        config: String,
        secondary_config: Option<String>,
    ) -> Result<PooledClient> {
        let pool = create_pool(&config).await?;
        let secondary_pool = if let Some(sec_conf) = secondary_config {
            Some(create_pool(&sec_conf).await?)
        } else {
            None
        };
        Ok(Self {
            pool,
            secondary_pool,
            statement_cache: Arc::new(StatementCache::new()),
        })
    }

    pub(crate) fn primary_only(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            secondary_pool: None,
            statement_cache: self.statement_cache.clone(),
        }
    }

    /// Refreshes pool occupancy gauges before checking out a connection.
    fn record_pool_metrics(&self) {
        crate::metrics::record_pool_metrics("primary", &self.pool.state());
        if let Some(pool) = &self.secondary_pool {
            crate::metrics::record_pool_metrics("secondary", &pool.state());
        }
    }

    pub(crate) async fn get_owned(&self) -> Result<PgConnection<'static>> {
        self.record_pool_metrics();
        self.pool.get_owned().await.map_err(Into::into)
    }

    pub async fn get(&self, query_type: QueryType) -> Result<PgConnection<'_>> {
        self.record_pool_metrics();
        match query_type {
            QueryType::RW => self.pool.get().await.map_err(Into::into),
            QueryType::RO => match self.secondary_pool {
                Some(ref pool) => pool.get().await.map_err(Into::into),
                _ => self.pool.get().await.map_err(Into::into),
            },
        }
    }

    pub async fn prepare_cached(
        &self,
        query: &str,
        query_type: QueryType,
    ) -> Result<(PgConnection<'_>, Statement)> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_get = std::time::Instant::now();
        let conn = self.get(query_type).await?;
        let get_ms = t_get.elapsed().as_secs_f64() * 1000.0;
        let t_prepare = std::time::Instant::now();
        let statement = conn.prepare_cached(query).await?;
        if profile {
            tracing::debug!(
                get_ms,
                prepare_ms = t_prepare.elapsed().as_secs_f64() * 1000.0,
                "pooled client prepare cached"
            );
        }
        Ok((conn, statement))
    }

    pub async fn prepare(&self, query: &str, query_type: QueryType) -> Result<Statement> {
        let conn = self.get(query_type).await?;
        conn.prepare(query).await.map_err(Into::into)
    }

    pub async fn query<T>(
        &self,
        statement: &T,
        query_type: QueryType,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>>
    where
        T: ?Sized + ToStatement,
    {
        record_test_query();
        let conn = self.get(query_type).await?;
        conn.query(statement, params).await.map_err(Into::into)
    }

    pub async fn query_opt<T>(
        &self,
        statement: &T,
        query_type: QueryType,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>>
    where
        T: ?Sized + ToStatement,
    {
        record_test_query();
        let conn = self.get(query_type).await?;
        conn.query_opt(statement, params).await.map_err(Into::into)
    }

    pub async fn execute<T>(
        &self,
        statement: &T,
        query_type: QueryType,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64>
    where
        T: ?Sized + ToStatement,
    {
        record_test_query();
        let conn = self.get(query_type).await?;
        conn.execute(statement, params).await.map_err(Into::into)
    }

    pub async fn batch_execute(&self, query: &str, query_type: QueryType) -> Result<()> {
        record_test_query();
        let conn = self.get(query_type).await?;
        conn.batch_execute(query).await.map_err(Into::into)
    }
}

// wrap a managed connection with statement cache
pub struct PgConnectionManager {
    /// The postgres connection manager.
    pg_conn: PostgresConnectionManager<NoTls>,
}

/// The postgres connection with statement cache.
pub struct PgConnWithStmtCache {
    /// The postgres client.
    client: Client,
    discard_on_return: bool,
    /// The statement cache for the postgres database.
    statement_cache: Arc<StatementCache>,
}

impl Deref for PgConnWithStmtCache {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl DerefMut for PgConnWithStmtCache {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}

impl PgConnWithStmtCache {
    pub(crate) fn discard_on_return(&mut self) {
        self.discard_on_return = true;
    }

    pub async fn prepare_cached(&self, query: &str) -> Result<Statement> {
        self.statement_cache.prepare(&self.client, query).await
    }
}

impl PgConnectionManager {
    pub fn new(config: Config) -> Self {
        let pg_conn = PostgresConnectionManager::new(config, NoTls);
        Self { pg_conn }
    }
}

#[async_trait]
impl bb8::ManageConnection for PgConnectionManager {
    type Connection = PgConnWithStmtCache;
    type Error = Error;

    async fn connect(&self) -> std::result::Result<Self::Connection, Self::Error> {
        let client = self.pg_conn.connect().await?;
        // A direct Spark/Flink/Python job selects its workspace with
        // LAKESOUL_CURRENT_DOMAIN. Expose it to the RLS helper as a session
        // GUC; parameterized set_config avoids quoting issues.
        if let Ok(domain) = std::env::var("LAKESOUL_CURRENT_DOMAIN")
            && !domain.trim().is_empty()
        {
            client
                .execute(
                    "select set_config('lakesoul.current_domain', $1, false)",
                    &[&domain],
                )
                .await?;
        }
        Ok(PgConnWithStmtCache {
            client,
            discard_on_return: false,
            statement_cache: Arc::new(StatementCache::new()),
        })
    }

    async fn is_valid(
        &self,
        conn: &mut Self::Connection,
    ) -> std::result::Result<(), Self::Error> {
        self.pg_conn.is_valid(&mut conn.client).await
    }

    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        conn.discard_on_return || self.pg_conn.has_broken(&mut conn.client)
    }
}

impl Deref for PgConnectionManager {
    type Target = PostgresConnectionManager<NoTls>;

    fn deref(&self) -> &Self::Target {
        &self.pg_conn
    }
}

/// copied and modified from <https://github.com/bikeshedder/deadpool/blob/master/postgres/src/lib.rs>
impl fmt::Debug for StatementCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientWrapper")
            //.field("map", &self.map)
            .field("size", &self.size)
            .finish()
    }
}

// Allows us to use owned keys in a `HashMap`, but still be able to call `get`
// with borrowed keys instead of allocating them each time.
#[derive(Debug, Eq, Hash, PartialEq)]
struct StatementCacheKey<'a> {
    query: Cow<'a, str>,
    types: Cow<'a, [Type]>,
}

/// Representation of a cache of [`Statement`]s.
///
/// [`StatementCache`] is bound to one [`Client`], and [`Statement`]s generated
/// by that [`Client`] must not be used with other [`Client`]s.
///
/// It can be used like that:
/// ```rust,ignore
/// let client = pool.get().await?;
/// let stmt = client
///     .statement_cache
///     .prepare(&client, "SELECT 1")
///     .await;
/// let rows = client.query(stmt, &[]).await?;
/// ...
/// ```
///
/// Normally, you probably want to use the [`ClientWrapper::prepare_cached()`]
/// and [`ClientWrapper::prepare_typed_cached()`] methods instead (or the
/// similar ones on [`Transaction`]).
pub struct StatementCache {
    map: RwLock<HashMap<StatementCacheKey<'static>, Statement>>,
    size: AtomicUsize,
}

impl StatementCache {
    fn new() -> Self {
        Self {
            map: RwLock::new(HashMap::new()),
            size: AtomicUsize::new(0),
        }
    }

    /// Returns current size of this [`StatementCache`].
    pub fn size(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }

    /// Clears this [`StatementCache`].
    ///
    /// **Important: ** This only clears the [`StatementCache`] of one [`Client`]
    /// instance. If you want to clear the [`StatementCache`] of all [`Client`]s
    /// you should be calling `pool.manager().statement_caches.clear()` instead.
    pub fn clear(&self) {
        let mut map = self.map.write().unwrap();
        map.clear();
        self.size.store(0, Ordering::Relaxed);
    }

    /// Removes a [`Statement`] from this [`StatementCache`].
    ///
    /// **Important:** This only removes a [`Statement`] from one [`Client`]
    /// cache. If you want to remove a [`Statement`] from all
    /// [`StatementCaches`] you should be calling
    /// `pool.manager().statement_caches.remove()` instead.
    pub fn remove(&self, query: &str, types: &[Type]) -> Option<Statement> {
        let key = StatementCacheKey {
            query: Cow::Owned(query.to_owned()),
            types: Cow::Owned(types.to_owned()),
        };
        let mut map = self.map.write().unwrap();
        let removed = map.remove(&key);
        if removed.is_some() {
            let _ = self.size.fetch_sub(1, Ordering::Relaxed);
        }
        removed
    }

    /// Returns a [`Statement`] from this [`StatementCache`].
    fn get(&self, query: &str, types: &[Type]) -> Option<Statement> {
        let key = StatementCacheKey {
            query: Cow::Borrowed(query),
            types: Cow::Borrowed(types),
        };
        self.map.read().unwrap().get(&key).map(ToOwned::to_owned)
    }

    /// Inserts a [`Statement`] into this [`StatementCache`].
    fn insert(&self, query: &str, types: &[Type], stmt: Statement) {
        let key = StatementCacheKey {
            query: Cow::Owned(query.to_owned()),
            types: Cow::Owned(types.to_owned()),
        };
        let mut map = self.map.write().unwrap();
        if map.insert(key, stmt).is_none() {
            let _ = self.size.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Creates a new prepared [`Statement`] using this [`StatementCache`], if
    /// possible.
    ///
    /// See [`tokio_postgres::Client::prepare()`].
    pub async fn prepare(&self, client: &Client, query: &str) -> Result<Statement> {
        self.prepare_typed(client, query, &[]).await
    }

    /// Creates a new prepared [`Statement`] with specifying its [`Type`]s
    /// explicitly using this [`StatementCache`], if possible.
    ///
    /// See [`tokio_postgres::Client::prepare_typed()`].
    pub async fn prepare_typed(
        &self,
        client: &Client,
        query: &str,
        types: &[Type],
    ) -> Result<Statement> {
        match self.get(query, types) {
            Some(statement) => Ok(statement),
            None => {
                let stmt = client.prepare_typed(query, types).await?;
                self.insert(query, types, stmt.clone());
                Ok(stmt)
            }
        }
    }
}
