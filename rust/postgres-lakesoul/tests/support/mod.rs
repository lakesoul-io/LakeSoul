// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Real-process SQL compatibility harness.
//!
//! One [`run_suite`] call owns a freshly created LakeSoul namespace, a
//! disposable warehouse directory, a matching reference schema in the
//! metadata PostgreSQL database, and one `postgres-lakesoul` process bound to
//! dynamically allocated PostgreSQL and metrics ports.
//!
//! The suite is handed clients whose unqualified SQL resolves to the same
//! fixture tables on both sides:
//!
//! * `items(id INTEGER, val INTEGER, label TEXT)`
//! * `empty_items(...)` with the same schema and no rows
//! * `pk_items(id BIGINT NOT NULL PRIMARY KEY, val BIGINT, label TEXT)`,
//!   written in two independent commits
//!
//! Nothing is skipped when the metadata database, the binary, or a socket is
//! unavailable: setup errors fail the test, and cleanup always runs, including
//! after suite panics.
//!
//! [`run_distributed_insert_suite`] serves the same base fixtures from two
//! real Flight workers and disables local fallback, so an `INSERT` either runs
//! on the workers or fails instead of silently reverting to the coordinator.

mod catalog;
pub mod compare;
mod identity;
mod observed;
mod peer;
mod retry;
mod state;
mod storage;
pub mod text_maintenance;
pub mod tpch;
mod tpch_driver;
mod tpch_workers;
pub mod vector;
mod writer_check;

pub use identity::{IdentityRows, TableIdentity};
pub use observed::ParameterProbe;
pub use writer_check::{Outcome, TableBaseline, Writer};

use std::any::Any;
use std::future::Future;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use datafusion::prelude::SessionContext;
use futures::FutureExt;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::session::{LakeSoulSessionFactory, LakeSoulSessionOptions};
use lakesoul_metadata::{
    Claims, JwtServer, MetaDataClient, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY,
    pg_config_from_env,
};
use lakesoul_metadata_proto::entity::Namespace;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, Config, NoTls};
use uuid::Uuid;

// Port-zero reservations must be released before exec. Serialize only this
// handoff through readiness, so another suite cannot reserve a released port
// while the first child has not bound it yet. Suite queries still run in parallel.
static STARTUP_GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Held by every case that creates or drops a trigger on a shared metadata
/// table such as `public.partition_info`, or that holds a writer's metadata
/// statement, from the start of its window through its end.
///
/// Trigger DDL takes a table lock that PostgreSQL queues every later access
/// behind: `CREATE TRIGGER` takes `SHARE ROW EXCLUSIVE` and `DROP TRIGGER`
/// `ACCESS EXCLUSIVE`. A case whose writer is held (at a gate, or paused
/// after its share lock on `table_info`) while the test waits on a peer would
/// then never see that peer finish: the peer is queued behind another suite's
/// trigger DDL, which waits for the held writer. PostgreSQL cannot detect that
/// cycle through the test process, so it ends only in timeouts.
///
/// [`SUITE_EXCLUSION`] prevents exclusive fault-injection suites from
/// overlapping with ordinary suites or each other on the shared metadata
/// tables; this mutex remains as defense-in-depth inside fault windows.
pub static METADATA_FAULTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Read-write gate across the suite runners in the `contracts` binary.
///
/// Ordinary suites hold a shared read lock and continue running in parallel
/// under `--test-threads=4`. Suites that install fault triggers or hold
/// metadata statements on shared tables run via [`run_exclusive_suite`] /
/// [`run_exclusive_distributed_insert_suite`] and hold the exclusive write
/// lock for their entire lifetime (startup through teardown).
///
/// Only the `run_*_suite` runners take this lock. A test's own metadata
/// connections outside its runner (the post-suite checks in
/// `harness_cleanup_contract`) and servers a test starts itself
/// (`tls_contract`) hold none. They only read and change rows in short
/// transactions, so they can wait behind trigger DDL but never hold a lock a
/// fault window waits on.
static SUITE_EXCLUSION: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

tokio::task_local! {
    static IN_EXCLUSIVE_SUITE: bool;
}

/// Panic unless the current task runs inside an exclusive suite
/// ([`run_exclusive_suite`] or [`run_exclusive_distributed_insert_suite`]).
///
/// The flag is task-local: a task started with `tokio::spawn` does not
/// inherit it, so fault injection must be set up in the suite's own task.
#[track_caller]
pub fn assert_exclusive_suite(what: &str) {
    assert!(
        IN_EXCLUSIVE_SUITE.try_with(|flag| *flag).unwrap_or(false),
        "{what} must run inside support::run_exclusive_suite or \
         support::run_exclusive_distributed_insert_suite, in the suite's own \
         task: a task started with tokio::spawn does not inherit the \
         exclusive-suite flag"
    );
}

/// Upper bound for one connect or fixture-management operation.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper bound for the child process to answer protocol and fixture queries.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// Upper bound for the entire suite body, including all client queries.
const SUITE_TIMEOUT: Duration = Duration::from_secs(180);
/// Upper bound for a suite that sends its writes through a Flight stage.
const DISTRIBUTED_SUITE_TIMEOUT: Duration = Duration::from_secs(600);
/// Upper bound for one cleanup step.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(20);
/// Test-only controlled-failure switch. `startup` makes the harness launch a
/// deliberately invalid command line; any other value belongs to the suite.
const FAULT_ENV: &str = "LAKESOUL_SQL_COMPAT_FAULT";

/// Session settings applied identically to both sides so textual and temporal
/// output has one deterministic environment.
const SESSION_SETTINGS: &[&str] = &[
    "SET TIME ZONE 'UTC'",
    "SET DateStyle = 'ISO, YMD'",
    "SET client_encoding = 'UTF8'",
    "SET statement_timeout = '60s'",
];

// Both backends consume these exact inputs; only their DDL/upsert syntax differs.
const ITEM_VALUES: &str =
    "(1, 10, 'a'), (1, NULL, ''), (2, 20, ' β '), (NULL, NULL, NULL)";
const PK_FIRST: &str = "(1, 10, 'old'), (2, 20, 'keep')";
const PK_SECOND: &str = "(1, 99, 'new'), (3, 30, 'added')";

/// Real clients and fixture coordinates for one isolated suite run.
pub struct Harness {
    /// LakeSoul PostgreSQL protocol client connected to the fresh namespace.
    pub lake: Client,
    /// PostgreSQL reference client connected to the isolated reference schema.
    pub reference: Client,
    /// LakeSoul namespace (the PG `dbname` used by [`Harness::lake`]).
    pub lake_namespace: String,
    /// PostgreSQL schema (the `search_path` used by [`Harness::reference`]).
    pub reference_schema: String,
    /// Dynamically assigned PostgreSQL listen address.
    pub lake_addr: SocketAddr,
    /// Dynamically assigned Prometheus metrics address.
    pub metrics_addr: SocketAddr,
    /// Disposable warehouse directory.
    pub warehouse_dir: PathBuf,
    state: StartupState,
}

/// Run one SQL compatibility suite against a real `postgres-lakesoul` child.
///
/// The future is polled until it completes or [`SUITE_TIMEOUT`] elapses. On
/// every error path (startup, assertion, panic, timeout) cleanup runs and the
/// returned error carries the child PID, reaping status, both port release
/// checks, the resource cleanup log and the server log tail.
pub async fn run_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Base, false, suite).await
}

/// Like [`run_suite`], but holds an exclusive lock across all contract suites
/// for the whole run (startup through teardown).
///
/// Required for suites that install `WriterGate` triggers or hold metadata
/// statements on shared tables such as `public.table_info` /
/// `public.partition_info`, so trigger DDL cannot block concurrent ordinary
/// suites into a 60s statement timeout.
pub async fn run_exclusive_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Base, true, suite).await
}

/// Run one suite against the [`run_suite`] fixtures with two real Flight
/// workers, so writes can be planned onto workers.
///
/// The workers are built directly, not through the TPC-H workload switch, and
/// no TPC-H data is prepared: the suite sees exactly the base tables, planned
/// with `--discovery static --distributed-fallback-local=false`, so a
/// statement either runs distributed or fails instead of silently reverting to
/// the coordinator.
pub async fn run_distributed_insert_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Distributed, false, suite).await
}

/// Like [`run_distributed_insert_suite`], but holds the exclusive suite lock
/// required for `WriterGate` / `MetadataProxy` fault injection.
pub async fn run_exclusive_distributed_insert_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Distributed, true, suite).await
}

/// Prepare physical storage fixtures before the server's catalog is loaded.
pub async fn run_storage_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Storage, false, suite).await
}

/// Prepare both namespace/database fixtures before starting the real server.
pub async fn run_catalog_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Catalog, false, suite).await
}

/// Build committed vector indexes before the server discovers the catalog.
pub async fn run_vector_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Vector, false, suite).await
}

/// Base fixtures with the server's IVM entry enabled.
pub async fn run_ivm_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Ivm, false, suite).await
}

/// Run one suite with `--max-staged-files-per-transaction` /
/// `--max-staged-bytes-per-transaction` set on the server, so the front-end
/// staged-write limits are exercised through real statements.
pub async fn run_staged_limit_suite<F>(
    files: Option<usize>,
    bytes: Option<u64>,
    suite: F,
) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::StagedLimit { files, bytes }, false, suite).await
}

/// Prepare the pinned TPC-H dataset before the real PG server loads its catalog.
pub async fn run_tpch_suite<F>(config: tpch::TpchConfig, suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Tpch(config), false, suite).await
}

/// Base fixtures with the server started with `--jwt-auth`.
///
/// The harness mints its tokens with the secret the child derives from the
/// same metadata environment, and every harness connection authenticates
/// with one; [`Harness::connect_attempt`] reaches the raw handshake.
pub async fn run_jwt_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::JwtAuth, false, suite).await
}

/// Base fixtures with the server started with `--jwt-auth --rbac`. The base
/// namespace and its tables are `public`; [`Harness::namespace_of`] names a
/// namespace owned by [`RBAC_TEAM_A`] and one owned by [`RBAC_TEAM_B`].
pub async fn run_rbac_suite<F>(suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    run_fixture_suite(Fixtures::Rbac, false, suite).await
}

enum Fixtures {
    Base,
    Ivm,
    Storage,
    Catalog,
    Vector,
    /// The base tables with two real Flight workers.
    Distributed,
    /// The base tables behind `--jwt-auth`.
    JwtAuth,
    /// The base tables behind `--jwt-auth --rbac`, plus one namespace in
    /// [`RBAC_TEAM_A`] and one in [`RBAC_TEAM_B`].
    Rbac,
    /// The base tables with the staged-write limits enabled on the server.
    StagedLimit {
        files: Option<usize>,
        bytes: Option<u64>,
    },
    Tpch(tpch::TpchConfig),
}

async fn run_fixture_suite<F>(fixtures: Fixtures, exclusive: bool, suite: F) -> Result<()>
where
    F: for<'a> FnOnce(&'a Harness) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>,
{
    // Acquire before `SUITE_TIMEOUT` so waiting for an exclusive fault
    // window does not count against this suite's execution budget.
    let (_read_guard, _write_guard) = if exclusive {
        (None, Some(SUITE_EXCLUSION.write().await))
    } else {
        (Some(SUITE_EXCLUSION.read().await), None)
    };
    let fault = std::env::var(FAULT_ENV).ok();
    let suite_timeout = match &fixtures {
        // SF100 bootstraps and full recomputes are minutes each; the
        // measured queries alone exceed an hour.
        Fixtures::Tpch(config) if config.scale == "100" => Duration::from_secs(4 * 3600),
        Fixtures::Tpch(_) => Duration::from_secs(3600),
        // Every statement that has a scan also crosses a Flight stage, so the
        // same matrix costs more than the coordinator-only run.
        Fixtures::Distributed => DISTRIBUTED_SUITE_TIMEOUT,
        _ => SUITE_TIMEOUT,
    };
    let mut state = StartupState::new(&fixtures)
        .await
        .context("create SQL compatibility harness")?;

    let prepared = AssertUnwindSafe(state.prepare(fault.as_deref(), fixtures))
        .catch_unwind()
        .await;
    let startup_error = match prepared {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(format!("startup failed: {error:#}")),
        Err(payload) => Some(format!("startup panicked: {}", panic_message(payload))),
    };
    if let Some(startup_error) = startup_error {
        let logs = state.log_tail();
        let cleanup = state.cleanup().await;
        return Err(failure(startup_error, &cleanup, &logs));
    }

    let harness = state.finish();
    eprintln!(
        "sql-compat ready: namespace={} reference_schema={} pg={} metrics={} warehouse={}",
        harness.lake_namespace,
        harness.reference_schema,
        harness.lake_addr,
        harness.metrics_addr,
        harness.warehouse_dir.display()
    );
    let suite_future = AssertUnwindSafe(suite(&harness)).catch_unwind();
    let suite_result = if exclusive {
        tokio::time::timeout(suite_timeout, IN_EXCLUSIVE_SUITE.scope(true, suite_future))
            .await
    } else {
        tokio::time::timeout(suite_timeout, suite_future).await
    };

    let primary = match suite_result {
        Err(_) => Some(format!("suite timed out after {suite_timeout:?}")),
        Ok(Ok(Ok(()))) => None,
        Ok(Ok(Err(error))) => Some(format!("suite failed: {error:#}")),
        Ok(Err(payload)) => Some(format!("suite panicked: {}", panic_message(payload))),
    };
    let logs = harness.state.log_tail();
    let cleanup = harness.shutdown().await;
    eprintln!("{}", cleanup.proof());

    match primary {
        Some(primary) => Err(failure(primary, &cleanup, &logs)),
        None if !cleanup.errors.is_empty() => Err(failure(
            "suite completed but cleanup reported errors".to_string(),
            &cleanup,
            &logs,
        )),
        None => Ok(()),
    }
}

impl Harness {
    /// Management session used to create fixtures with LakeSoul-only schemas.
    pub fn management(&self) -> &SessionContext {
        &self.state.management
    }

    /// Record a fault trigger installed on a shared metadata table, so
    /// teardown drops it if its case never does.
    pub fn register_metadata_fault(&self, fault: &str, table: &'static str) {
        self.state
            .metadata_faults
            .lock()
            .push((fault.to_owned(), table));
    }

    /// Forget a fault trigger its case has dropped.
    pub fn forget_metadata_fault(&self, fault: &str) {
        self.state
            .metadata_faults
            .lock()
            .retain(|(name, _)| name != fault);
    }

    /// Metadata client used to create fixtures with exact schemas.
    pub fn meta(&self) -> &Arc<MetaDataClient> {
        &self.state.meta
    }

    /// The IVM views in this suite's namespace that use the Tier-2 fallback
    /// (full recompute) instead of incremental maintenance.
    pub async fn ivm_fallbacks(&self) -> Result<Vec<(String, String)>> {
        let pool = self.state.meta.pooled_client();
        let client = {
            let guard = pool.lock().await;
            guard.clone()
        };
        let rows = client
            .query(
                "select t.table_name, coalesce(v.spec->>'reason', '')
                 from ivm.views v
                 join table_info t on t.table_id = v.view_id
                 where t.table_namespace = $1
                   and v.spec->>'kind' = 'fallback'
                 order by t.table_name",
                lakesoul_metadata::QueryType::RO,
                &[&self.lake_namespace],
            )
            .await
            .map_err(|error| anyhow!("list IVM fallback views: {error}"))?;
        Ok(rows
            .iter()
            .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
            .collect())
    }

    /// `hashBucketNum` property of every table in this suite's namespace.
    pub async fn table_hash_buckets(&self) -> Result<Vec<(String, String)>> {
        let pool = self.state.meta.pooled_client();
        let client = {
            let guard = pool.lock().await;
            guard.clone()
        };
        let rows = client
            .query(
                "select table_name, coalesce(properties->>'hashBucketNum', '')
                 from table_info
                 where table_namespace = $1
                 order by table_name",
                lakesoul_metadata::QueryType::RO,
                &[&self.lake_namespace],
            )
            .await
            .map_err(|error| anyhow!("list table hash buckets: {error}"))?;
        Ok(rows
            .iter()
            .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
            .collect())
    }

    async fn shutdown(self) -> CleanupOutcome {
        let Harness {
            lake,
            reference,
            mut state,
            ..
        } = self;
        drop(lake);
        drop(reference);
        state.cleanup().await
    }
}

/// Resources built by one harness startup.
///
/// Fields become `Some` as startup advances, so the same cleanup routine can
/// reclaim a partially initialized run after any startup error.
struct StartupState {
    namespace: String,
    reference_schema: String,
    warehouse_dir: PathBuf,
    warehouse_url: String,
    log_path: PathBuf,
    temp_dir: Option<TempDir>,
    meta: Arc<MetaDataClient>,
    management: Arc<SessionContext>,
    reference_config: Config,
    reference_client: Option<Client>,
    reference_task: Option<JoinHandle<()>>,
    lake_client: Option<Client>,
    lake_task: Option<JoinHandle<()>>,
    child: Option<ChildGuard>,
    peers: parking_lot::Mutex<Vec<peer::PeerCoordinator>>,
    workers: Option<tpch_workers::Workers>,
    lake_addr: Option<SocketAddr>,
    metrics_addr: Option<SocketAddr>,
    namespace_created: bool,
    ivm: bool,
    /// Whether this suite materialized a TPC-H fixture (benchmark server
    /// overrides are scoped to these suites).
    tpch: bool,
    /// Local disk cache directory for the server child, when the fixture
    /// enables `LAKESOUL_CACHE`.
    cache_dir: Option<PathBuf>,
    /// Persistent TPC-H fixture manifest/state, when the run was given a
    /// fixture directory.
    tpch_fixture: Option<tpch::TpchFixtureState>,
    /// Frozen TPC-H source base state, kept in memory for disposable runs and
    /// mirrored from the manifest for persistent fixtures.
    tpch_base: Option<tpch::TpchBaseSnapshot>,
    /// Set for a `--jwt-auth` server: signs the harness's own tokens.
    jwt: Option<Arc<JwtServer>>,
    /// Start the server with `--rbac` as well.
    rbac: bool,
    /// `--max-staged-files-per-transaction` for a staged-limit suite.
    staged_files_limit: Option<usize>,
    /// `--max-staged-bytes-per-transaction` for a staged-limit suite.
    staged_bytes_limit: Option<u64>,
    /// `(domain, namespace)` for each namespace created in a domain of its
    /// own; their teardown is `extra_namespaces`'.
    domain_namespaces: Vec<(String, String)>,
    created_tables: Vec<String>,
    extra_namespaces: Vec<(String, Vec<String>)>,
    connections: parking_lot::Mutex<Vec<JoinHandle<()>>>,
    /// `(trigger, table)` of every metadata fault trigger still installed, so
    /// teardown can drop what a cancelled case left on the shared tables.
    metadata_faults: parking_lot::Mutex<Vec<(String, &'static str)>>,
    /// `(namespace, table_id)` of every table the suite captured or
    /// snapshotted. A table dropped mid-run has no name or path row left to
    /// find its id by, so teardown checks these ids as well.
    table_ids: parking_lot::Mutex<std::collections::BTreeSet<(String, String)>>,
}

impl StartupState {
    async fn new(fixtures: &Fixtures) -> Result<Self> {
        let tpch = matches!(fixtures, Fixtures::Tpch(_));
        let persistent = match fixtures {
            Fixtures::Tpch(config) => tpch::persistent_fixture_for_new(config)?,
            _ => None,
        };
        let uuid = Uuid::new_v4().simple().to_string();
        let suffix = &uuid[..16];
        let fresh_namespace = format!("sqlcompat_{suffix}");
        let reference_schema = format!("sqlcompat_ref_{suffix}");
        let (namespace, persistent_warehouse, tpch_fixture) = match persistent {
            Some((state, persisted_namespace)) => {
                let namespace = if persisted_namespace.is_empty() {
                    fresh_namespace
                } else {
                    persisted_namespace
                };
                let warehouse = state.warehouse_dir.clone();
                (namespace, Some(warehouse), Some(state))
            }
            None => (fresh_namespace, None, None),
        };

        let temp_dir = tempfile::Builder::new()
            .prefix("lakesoul-sql-compat-")
            .tempdir()
            .context("create disposable warehouse directory")?;
        let warehouse_dir =
            persistent_warehouse.unwrap_or_else(|| temp_dir.path().join("warehouse"));
        std::fs::create_dir_all(&warehouse_dir)
            .with_context(|| format!("create {}", warehouse_dir.display()))?;
        let warehouse_url = format!("file://{}", warehouse_dir.to_string_lossy());
        let log_path = temp_dir.path().join("postgres-lakesoul.log");

        let reference_config = reference_config_from_env()?;

        let meta = bounded(OPERATION_TIMEOUT, "create metadata client", async {
            MetaDataClient::from_env()
                .await
                .map_err(|error| format!("{error:?}"))
        })
        .await
        .context("metadata PostgreSQL is required; no test is skipped without it")?;
        let meta = Arc::new(meta);

        let factory = LakeSoulSessionFactory::new(
            Arc::clone(&meta),
            &CoreArgs {
                warehouse_prefix: Some(warehouse_url.clone()),
                ..CoreArgs::default()
            },
        )
        .map_err(|error| anyhow!("create LakeSoul session factory: {error:?}"))?;
        let management = factory
            .create_session(&LakeSoulSessionOptions {
                default_schema: namespace.clone(),
                time_zone: Some("UTC".to_string()),
                ..LakeSoulSessionOptions::default()
            })
            .map_err(|error| anyhow!("create management SessionContext: {error:?}"))?;

        let (reference_client, reference_task) =
            connect_pg(&reference_config, "sql_compat_reference").await?;
        configure_session(&reference_client).await?;

        Ok(Self {
            namespace,
            reference_schema,
            warehouse_dir,
            warehouse_url,
            log_path,
            temp_dir: Some(temp_dir),
            meta,
            management,
            reference_config,
            reference_client: Some(reference_client),
            reference_task: Some(reference_task),
            lake_client: None,
            lake_task: None,
            child: None,
            peers: parking_lot::Mutex::new(Vec::new()),
            workers: None,
            lake_addr: None,
            metrics_addr: None,
            namespace_created: false,
            ivm: false,
            tpch,
            cache_dir: None,
            tpch_fixture,
            tpch_base: None,
            jwt: None,
            rbac: false,
            staged_files_limit: None,
            staged_bytes_limit: None,
            domain_namespaces: Vec::new(),
            created_tables: Vec::new(),
            extra_namespaces: Vec::new(),
            connections: parking_lot::Mutex::new(Vec::new()),
            table_ids: parking_lot::Mutex::default(),
            metadata_faults: parking_lot::Mutex::default(),
        })
    }

    async fn prepare(&mut self, fault: Option<&str>, fixtures: Fixtures) -> Result<()> {
        let reusable_fixture = self
            .tpch_fixture
            .as_ref()
            .is_some_and(|fixture| fixture.reused);
        self.create_reference_fixtures().await?;
        if !reusable_fixture {
            self.create_lake_fixtures().await?;
        }
        match fixtures {
            Fixtures::Base => {}
            Fixtures::JwtAuth => {
                self.jwt = Some(Arc::new(JwtServer::new(self.meta.get_client_secret())));
                // A namespace owned by a domain no harness token carries:
                // authentication alone must not hide it.
                self.create_domain_namespace("other_domain", JWT_OTHER_DOMAIN)
                    .await?;
            }
            Fixtures::Rbac => {
                self.jwt = Some(Arc::new(JwtServer::new(self.meta.get_client_secret())));
                self.rbac = true;
                self.create_domain_namespace("team_a", RBAC_TEAM_A).await?;
                self.create_domain_namespace("team_b", RBAC_TEAM_B).await?;
                if let Some(client) = &self.reference_client {
                    state::seed_domain_user_on(client, "public", LAKE_USER).await?;
                }
            }
            Fixtures::Ivm => {
                self.ivm = true;
                self.create_ivm_fixtures().await?;
            }
            Fixtures::StagedLimit { files, bytes } => {
                self.staged_files_limit = files;
                self.staged_bytes_limit = bytes;
            }
            Fixtures::Distributed => {
                // A distributed `INSERT` suite: the base fixtures, served by
                // two real Flight workers so a write can be planned onto them.
                // No TPC-H data and no environment switch.
                let mut workers = tpch_workers::Workers::new();
                workers.start(&self.warehouse_url).await?;
                self.workers = Some(workers);
            }
            Fixtures::Storage => self.create_storage_fixtures().await?,
            Fixtures::Catalog => self.create_catalog_fixtures().await?,
            Fixtures::Vector => self.create_vector_fixtures().await?,
            Fixtures::Tpch(config) => {
                if config.cache {
                    let dir = self
                        .temp_dir
                        .as_ref()
                        .expect("startup temp dir")
                        .path()
                        .join("lakesoul-cache");
                    std::fs::create_dir_all(&dir)
                        .with_context(|| format!("create {}", dir.display()))?;
                    self.cache_dir = Some(dir);
                }
                self.workers = tpch_workers::Workers::configured()?;
                if let Some(workers) = &mut self.workers {
                    ensure!(
                        config.layout != "pk",
                        "distributed TPC-H requires nopk or pkmonth; unpartitioned PK scans stay local"
                    );
                    workers.start(&self.warehouse_url).await?;
                }
                match self.tpch_fixture.as_ref().map(|fixture| fixture.reused) {
                    Some(true) => {
                        self.reuse_tpch_fixture(&config).await?;
                        // The reused fixture owns an existing namespace; mark
                        // it for cleanup so a final drop reclaims its metadata.
                        self.namespace_created = true;
                    }
                    Some(false) => {
                        self.create_tpch_fixtures(&config).await?;
                        self.capture_tpch_fixture_manifest(&config).await?;
                    }
                    None => {
                        self.create_tpch_fixtures(&config).await?;
                        self.tpch_base = Some(
                            tpch::capture_tpch_base_snapshot(&self.meta, &self.namespace)
                                .await?,
                        );
                    }
                }
            }
        }
        let _startup = STARTUP_GATE.lock().await;
        self.launch_server(fault).await?;
        tokio::time::timeout(STARTUP_TIMEOUT, self.wait_until_ready())
            .await
            .context("server readiness deadline elapsed")??;
        Ok(())
    }

    async fn create_reference_fixtures(&self) -> Result<()> {
        let client = self
            .reference_client
            .as_ref()
            .ok_or_else(|| anyhow!("reference connection is unavailable"))?;
        let schema = &self.reference_schema;

        reference_execute(client, &format!("CREATE SCHEMA \"{schema}\"")).await?;
        reference_execute(client, &format!("SET search_path TO \"{schema}\"")).await?;
        reference_execute(
            client,
            &format!(
                "CREATE TABLE \"{schema}\".items (\
                   id INTEGER, val INTEGER, label TEXT COLLATE \"C\"\
                 )"
            ),
        )
        .await?;
        reference_execute(
            client,
            &format!(
                "CREATE TABLE \"{schema}\".empty_items (\
                   id INTEGER, val INTEGER, label TEXT COLLATE \"C\"\
                 )"
            ),
        )
        .await?;
        reference_execute(
            client,
            &format!(
                "CREATE TABLE \"{schema}\".pk_items (\
                   id BIGINT NOT NULL PRIMARY KEY, val BIGINT, \
                   label TEXT COLLATE \"C\"\
                 )"
            ),
        )
        .await?;
        reference_execute(
            client,
            &format!(
                "CREATE TABLE \"{schema}\".range_items (\
                   part INTEGER NOT NULL, id INTEGER NOT NULL, val INTEGER\
                 )"
            ),
        )
        .await?;

        reference_execute(
            client,
            &format!(
                "INSERT INTO \"{schema}\".items (id, val, label) VALUES {ITEM_VALUES}"
            ),
        )
        .await?;
        reference_execute(
            client,
            &format!(
                "INSERT INTO \"{schema}\".pk_items (id, val, label) VALUES {PK_FIRST}"
            ),
        )
        .await?;
        reference_execute(
            client,
            &format!(
                "INSERT INTO \"{schema}\".pk_items (id, val, label) VALUES {PK_SECOND} \
                 ON CONFLICT (id) DO UPDATE \
                   SET val = EXCLUDED.val, label = EXCLUDED.label"
            ),
        )
        .await?;

        ensure_eq(
            "reference items",
            reference_row_count(client, &format!("SELECT * FROM \"{schema}\".items"))
                .await?,
            4,
        )?;
        ensure_eq(
            "reference empty_items",
            reference_row_count(
                client,
                &format!("SELECT * FROM \"{schema}\".empty_items"),
            )
            .await?,
            0,
        )?;
        ensure_eq(
            "reference pk_items",
            reference_row_count(client, &format!("SELECT * FROM \"{schema}\".pk_items"))
                .await?,
            3,
        )?;
        Ok(())
    }

    async fn create_ivm_fixtures(&mut self) -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use lakesoul_ivm::{
            IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IvmTableOptions, PhysicalFormat,
            create_ivm_table,
        };

        let namespace = self.namespace.clone();
        let create = |name: &str, epoch: bool| {
            let mut fields = vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, true),
                Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            ];
            if epoch {
                fields.push(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false));
            }
            let schema = Arc::new(Schema::new(fields));
            let location = format!(
                "{}/{namespace}/{name}",
                self.warehouse_url.trim_end_matches('/')
            );
            IvmTableOptions::new(name, location, schema)
                .with_namespace(namespace.clone())
                .with_primary_keys(vec!["k".to_string()])
                .with_bucket_columns(vec!["k".to_string()])
                .with_file_format(PhysicalFormat::Vortex)
        };
        for (name, epoch) in [("ivm_target", true), ("ivm_target_no_epoch", false)] {
            let table = create_ivm_table(&self.meta, create(name, epoch))
                .await
                .map_err(|error| anyhow!("{error:?}"))?;
            // The IVM table helper marks the table internal; the PostgreSQL
            // catalog hides internal tables, so remove only that marker and
            // the bucket property it guards.  The primary key still gives the
            // same bucket layout.
            let info = self
                .meta
                .get_table_info_by_table_id(&table.table_id)
                .await?
                .ok_or_else(|| anyhow!("{name} disappeared after creation"))?;
            let mut properties: serde_json::Value =
                serde_json::from_str(&info.properties)
                    .with_context(|| format!("parse {name} properties"))?;
            if let Some(object) = properties.as_object_mut() {
                object.remove("lakesoul.ivm.internal");
                object.remove("lakesoul.ivm.bucket_columns");
            }
            self.meta
                .update_table_properties(&table.table_id, &properties.to_string())
                .await?;
            self.created_tables.push(name.to_string());
        }
        Ok(())
    }

    async fn create_lake_fixtures(&mut self) -> Result<()> {
        let context = Arc::clone(&self.management);
        let namespace = self.namespace.clone();
        let location = |table: &str| {
            format!(
                "{}/{namespace}/{table}",
                self.warehouse_url.trim_end_matches('/')
            )
        };

        management_execute(&context, &format!("CREATE SCHEMA lakesoul.{namespace}"))
            .await?;
        self.namespace_created = true;

        management_execute(
            &context,
            &format!(
                "CREATE EXTERNAL TABLE lakesoul.{namespace}.items (\
                   id INTEGER, val INTEGER, label TEXT\
                 ) STORED AS LAKESOUL LOCATION '{}' \
                 OPTIONS ('file_format' 'parquet')",
                location("items")
            ),
        )
        .await?;
        self.created_tables.push("items".to_string());
        management_execute(
            &context,
            &format!(
                "CREATE EXTERNAL TABLE lakesoul.{namespace}.empty_items (\
                   id INTEGER, val INTEGER, label TEXT\
                 ) STORED AS LAKESOUL LOCATION '{}' \
                 OPTIONS ('file_format' 'parquet')",
                location("empty_items")
            ),
        )
        .await?;
        self.created_tables.push("empty_items".to_string());
        management_execute(
            &context,
            &format!(
                "CREATE EXTERNAL TABLE lakesoul.{namespace}.pk_items (\
                   id BIGINT NOT NULL PRIMARY KEY, val BIGINT, label TEXT\
                 ) STORED AS LAKESOUL LOCATION '{}' \
                 OPTIONS ('file_format' 'parquet', 'hashBucketNum' '1')",
                location("pk_items")
            ),
        )
        .await?;
        self.created_tables.push("pk_items".to_string());
        management_execute(
            &context,
            &format!(
                "CREATE EXTERNAL TABLE lakesoul.{namespace}.range_items (\
                   part INTEGER NOT NULL, id INTEGER NOT NULL, val INTEGER\
                 ) STORED AS LAKESOUL PARTITIONED BY (part) LOCATION '{}' \
                 OPTIONS ('file_format' 'parquet')",
                location("range_items")
            ),
        )
        .await?;
        self.created_tables.push("range_items".to_string());

        management_execute(
            &context,
            &format!(
                "INSERT INTO lakesoul.{namespace}.items (id, val, label) VALUES {ITEM_VALUES}"
            ),
        )
        .await?;
        // Two independent commits: the second replaces key 1 across a file
        // version boundary and adds key 3.
        management_execute(
            &context,
            &format!(
                "INSERT INTO lakesoul.{namespace}.pk_items (id, val, label) VALUES {PK_FIRST}"
            ),
        )
        .await?;
        management_execute(
            &context,
            &format!(
                "INSERT OR REPLACE INTO lakesoul.{namespace}.pk_items (id, val, label) VALUES {PK_SECOND}"
            ),
        )
        .await?;

        ensure_eq(
            "lake items",
            management_row_count(&context, &namespace, "items").await?,
            4,
        )?;
        ensure_eq(
            "lake empty_items",
            management_row_count(&context, &namespace, "empty_items").await?,
            0,
        )?;
        ensure_eq(
            "lake pk_items",
            management_row_count(&context, &namespace, "pk_items").await?,
            3,
        )?;

        prove_pk_two_commits(&self.meta, &namespace).await
    }

    /// Ambient execution limits are benchmark settings and apply only to
    /// TPC-H fixture suites; ordinary contracts keep the fixed zero defaults.
    fn server_limit(&self, key: &str) -> String {
        if self.tpch {
            std::env::var(key).unwrap_or_else(|_| "0".to_string())
        } else {
            "0".to_string()
        }
    }

    async fn launch_server(&mut self, fault: Option<&str>) -> Result<()> {
        // Hold both listeners until the last moment so the two ports cannot
        // collide with each other, then release them for the child.
        let lake_listener =
            StdTcpListener::bind(("127.0.0.1", 0)).context("reserve PostgreSQL port")?;
        let metrics_listener =
            StdTcpListener::bind(("127.0.0.1", 0)).context("reserve metrics port")?;
        let lake_addr = lake_listener.local_addr().context("read PostgreSQL port")?;
        let metrics_addr = metrics_listener.local_addr().context("read metrics port")?;
        ensure!(
            lake_addr != metrics_addr,
            "PostgreSQL and metrics ports must differ"
        );
        drop(lake_listener);
        drop(metrics_listener);
        self.lake_addr = Some(lake_addr);
        self.metrics_addr = Some(metrics_addr);

        let log = std::fs::File::create(&self.log_path)
            .with_context(|| format!("create {}", self.log_path.display()))?;
        let log_err = log.try_clone().context("clone server log handle")?;

        let mut command = Command::new(env!("CARGO_BIN_EXE_postgres-lakesoul"));
        command
            .arg("--bind")
            .arg("127.0.0.1")
            .arg("--port")
            .arg(lake_addr.port().to_string())
            .arg("--metrics-addr")
            .arg(metrics_addr.to_string())
            .arg("--worker-threads")
            .arg(if self.tpch { "8" } else { "2" })
            .arg("--max-connections")
            .arg("16")
            .arg("--max-queries-per-user")
            .arg("16")
            .args(["--max-result-rows", "0", "--max-result-bytes", "0"])
            .args([
                "--memory-limit",
                &self.server_limit("LAKESOUL_MEMORY_LIMIT"),
                "--vortex-decode-budget",
                &self.server_limit("LAKESOUL_VORTEX_DECODE_BUDGET"),
            ])
            // Deferred-index maintenance has its own unit tests; a background
            // child in every contract suite would only add noise.
            .args(["--index-maintenance-executor", "off"])
            .arg("--warehouse-prefix")
            .arg(&self.warehouse_url)
            // The detached-query and RBAC suites exercise detached jobs.
            .arg("--jobs")
            .env("TZ", "UTC")
            .env_remove("LAKESOUL_DISTRIBUTED_WORKERS")
            .env_remove("LAKESOUL_K8S_WORKER_SERVICE")
            .env_remove("LAKESOUL_K8S_NAMESPACE")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_err));
        if let Some(cache_dir) = &self.cache_dir {
            // The IVM keyed lookups keep their per-file index in this cache;
            // without it every PK probe is a full state-table scan.  A larger
            // scale needs a larger cache to keep the per-file indexes
            // resident.
            let size = std::env::var("LAKESOUL_TPCH_CACHE_SIZE")
                .unwrap_or_else(|_| "2GiB".to_string());
            command
                .env("LAKESOUL_CACHE", "1")
                .env("LAKESOUL_CACHE_PATH", cache_dir)
                .env("LAKESOUL_CACHE_SIZE", size);
        }
        if let Some(workers) = &self.workers {
            command
                .args(["--discovery", "static", "--distributed-workers"])
                .arg(workers.urls())
                .args([
                    "--distributed-fallback-local=false",
                    "--distributed-bytes-per-partition",
                    "1",
                ]);
        } else {
            command.args(["--discovery", "none"]);
        }
        if self.jwt.is_some() {
            command.arg("--jwt-auth");
        } else {
            // An operator's environment must not turn authentication on for
            // suites that connect without a password.
            command.env_remove("LAKESOUL_PG_JWT_AUTH");
        }
        if self.rbac {
            command.arg("--rbac");
        } else {
            command.env_remove("LAKESOUL_PG_RBAC");
        }
        if fault == Some("startup") {
            // Controlled startup failure: clap rejects the unknown option and
            // the child exits non-zero before readiness.
            command.arg("--sql-compat-injected-startup-failure");
        }
        if let Some(files) = self.staged_files_limit {
            command.args(["--max-staged-files-per-transaction", &files.to_string()]);
        }
        if let Some(bytes) = self.staged_bytes_limit {
            command.args(["--max-staged-bytes-per-transaction", &bytes.to_string()]);
        }
        let child = command.spawn().with_context(|| {
            format!("spawn {}", env!("CARGO_BIN_EXE_postgres-lakesoul"))
        })?;
        self.child = Some(ChildGuard::new(child));
        Ok(())
    }

    async fn wait_until_ready(&mut self) -> Result<()> {
        let lake_addr = self
            .lake_addr
            .ok_or_else(|| anyhow!("PostgreSQL listen address was not assigned"))?;
        let metrics_addr = self
            .metrics_addr
            .ok_or_else(|| anyhow!("metrics listen address was not assigned"))?;
        let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
        let mut last_error = "no readiness attempt completed".to_string();

        loop {
            let exited = match self.child.as_mut() {
                Some(child) => child
                    .poll_exit()
                    .map_err(|error| anyhow!("poll server process: {error}"))?
                    .map(|status| (child.pid, status)),
                None => None,
            };
            if let Some((pid, status)) = exited {
                bail!(
                    "server exited before readiness (pid {pid}: {status}); server log:\n{}",
                    self.log_tail()
                );
            }
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "server was not ready within {STARTUP_TIMEOUT:?}: {last_error}; server log:\n{}",
                    self.log_tail()
                );
            }

            let config = self.authenticated(lake_config(lake_addr, &self.namespace))?;
            match connect_pg(&config, "sql_compat_lake").await {
                Ok((client, task)) => match readiness(&client).await {
                    Ok(()) => match check_metrics(metrics_addr).await {
                        Ok(()) => {
                            configure_session(&client).await?;
                            self.lake_client = Some(client);
                            self.lake_task = Some(task);
                            return Ok(());
                        }
                        Err(error) => {
                            last_error = error;
                            stop_connection(Some(client), Some(task)).await;
                        }
                    },
                    Err(ReadinessFailure::Fatal(error)) => {
                        stop_connection(Some(client), Some(task)).await;
                        bail!(
                            "server became reachable but its fixture state is wrong: {error}; \
                             server log:\n{}",
                            self.log_tail()
                        );
                    }
                    Err(ReadinessFailure::Retry(error)) => {
                        last_error = error;
                        stop_connection(Some(client), Some(task)).await;
                    }
                },
                Err(error) => last_error = format!("{error:#}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn finish(mut self) -> Harness {
        Harness {
            lake: self
                .lake_client
                .take()
                .expect("readiness stored a lake client"),
            reference: self
                .reference_client
                .take()
                .expect("setup stored a reference client"),
            lake_namespace: self.namespace.clone(),
            reference_schema: self.reference_schema.clone(),
            lake_addr: self.lake_addr.expect("server listen address"),
            metrics_addr: self.metrics_addr.expect("metrics listen address"),
            warehouse_dir: self.warehouse_dir.clone(),
            state: self,
        }
    }

    fn log_tail(&self) -> String {
        let bytes = std::fs::read(&self.log_path).unwrap_or_default();
        let start = bytes.len().saturating_sub(8 * 1024);
        String::from_utf8_lossy(&bytes[start..]).into_owned()
    }

    /// Reclaim every resource this run created, collecting all failures rather
    /// than stopping at the first one. Child reaping and both port bindings are
    /// checked explicitly; dropping a `Child` handle is not treated as proof.
    async fn cleanup(&mut self) -> CleanupOutcome {
        let mut outcome = CleanupOutcome::default();

        stop_connection_recorded(
            self.lake_client.take(),
            self.lake_task.take(),
            "lake protocol",
            &mut outcome,
        )
        .await;
        stop_connection_recorded(
            self.reference_client.take(),
            self.reference_task.take(),
            "reference",
            &mut outcome,
        )
        .await;
        for task in self.connections.get_mut().drain(..) {
            stop_connection_recorded(None, Some(task), "additional client", &mut outcome)
                .await;
        }

        for peer in self.peers.get_mut().drain(..) {
            peer.stop(&mut outcome);
        }

        if let Some(mut child) = self.child.take() {
            outcome.pid = Some(child.pid);
            match child.terminate() {
                Ok(status) => {
                    outcome.reaped = true;
                    outcome.exit = Some(status);
                    outcome
                        .resources
                        .push(format!("child pid {} reaped ({status})", child.pid));
                }
                Err(error) => {
                    outcome.reaped = child.exit.is_some();
                    outcome
                        .errors
                        .push(format!("reap child pid {}: {error}", child.pid));
                }
            }
        } else {
            outcome.reaped = true;
            outcome
                .resources
                .push("no child process was spawned".to_string());
        }

        if let Some(workers) = &mut self.workers {
            workers.stop(&mut outcome).await;
        }

        for (label, address) in [
            ("PostgreSQL", self.lake_addr),
            ("metrics", self.metrics_addr),
        ] {
            let Some(address) = address else {
                continue;
            };
            let released = StdTcpListener::bind(address).is_ok();
            outcome
                .ports_free
                .push((label.to_string(), address.port(), released));
            if released {
                outcome
                    .resources
                    .push(format!("{label} port {} released", address.port()));
            } else {
                outcome
                    .errors
                    .push(format!("{label} port {} is still bound", address.port()));
            }
        }

        // One metadata connection serves the namespace checks and the
        // reference schema drop. Without it no namespace can be verified, so
        // each one is kept (see `reclaim_namespace`).
        let metadata =
            match connect_pg(&self.reference_config, "sql_compat_cleanup").await {
                Ok(connection) => Some(connection),
                Err(error) => {
                    outcome
                        .errors
                        .push(format!("connect reference cleanup client: {error:#}"));
                    None
                }
            };

        let retained_fixture = self.tpch_fixture.as_ref().and_then(|fixture| {
            fixture
                .manifest
                .clone()
                .filter(|_| !fixture.drop_on_cleanup)
        });
        let mut namespaces = std::mem::take(&mut self.extra_namespaces);
        if self.namespace_created && retained_fixture.is_none() {
            namespaces.push((
                self.namespace.clone(),
                std::mem::take(&mut self.created_tables),
            ));
        }
        if namespaces.is_empty() && retained_fixture.is_none() {
            outcome
                .resources
                .push("metadata namespaces were not created".to_string());
        }
        let recorded = std::mem::take(self.table_ids.get_mut());
        let mut own_namespace_reclaimed = !self.namespace_created;
        for (namespace, tables) in namespaces {
            let recorded = recorded
                .iter()
                .filter(|(owner, _)| *owner == namespace)
                .map(|(_, table_id)| table_id.clone())
                .collect();
            let reclaimed = self
                .reclaim_namespace(
                    metadata.as_ref().map(|(client, _)| client),
                    namespace.clone(),
                    tables,
                    recorded,
                    &mut outcome,
                )
                .await;
            if namespace == self.namespace {
                own_namespace_reclaimed = reclaimed;
            }
        }
        if let Some(manifest) = retained_fixture {
            self.retain_persistent_namespace(
                metadata.as_ref().map(|(client, _)| client),
                self.namespace.clone(),
                manifest.protected_tables,
                &mut outcome,
            )
            .await;
        }

        // A fault trigger still installed means its case never reached its
        // own removal (a timeout or a panic). It would keep firing on the
        // shared metadata tables, so drop it, and fail the run.
        let faults = std::mem::take(self.metadata_faults.get_mut());
        if !faults.is_empty() {
            let _serialized = METADATA_FAULTS.lock().await;
            for (fault, table) in faults {
                let Some((client, _)) = metadata.as_ref() else {
                    outcome.errors.push(format!(
                        "metadata fault {fault} on {table} left installed: no cleanup connection"
                    ));
                    continue;
                };
                let sql = format!(
                    "DROP TRIGGER IF EXISTS {fault} ON public.{table}; \
                     DROP FUNCTION IF EXISTS public.{fault}(); \
                     DROP SEQUENCE IF EXISTS public.{fault};"
                );
                match bounded(CLEANUP_TIMEOUT, "drop metadata fault", client.batch_execute(&sql))
                    .await
                {
                    Ok(()) => outcome.errors.push(format!(
                        "metadata fault {fault} on {table} was still installed; dropped at teardown"
                    )),
                    Err(error) => outcome
                        .errors
                        .push(format!("drop metadata fault {fault} on {table}: {error:#}")),
                }
            }
        }

        // Index deletion is best-effort inside drop_table. A leftover shard of
        // any kind must still fail this harness; commits/leases reference it
        // by FK.
        match metadata.as_ref() {
            Some((client, _)) => match bounded(
                CLEANUP_TIMEOUT,
                "verify index cleanup",
                state::index_shards_under(client, &self.warehouse_url),
            )
            .await
            {
                Ok(shards) if shards.is_empty() => outcome
                    .resources
                    .push("owned index shards=0 (commit/lease FK cascade)".to_owned()),
                Ok(shards) => outcome
                    .errors
                    .push(format!("owned index shards remain: {shards:?}")),
                Err(error) => outcome
                    .errors
                    .push(format!("verify index cleanup: {error:#}")),
            },
            None => outcome
                .errors
                .push("index shards not verified: no cleanup connection".to_owned()),
        }

        let reference_schema = self.reference_schema.clone();
        match metadata {
            Some((client, task)) => {
                let sql = format!("DROP SCHEMA IF EXISTS \"{reference_schema}\" CASCADE");
                match bounded(CLEANUP_TIMEOUT, "drop reference schema", async {
                    client
                        .batch_execute(&sql)
                        .await
                        .map_err(|error| error.to_string())
                })
                .await
                {
                    Ok(()) => outcome
                        .resources
                        .push(format!("reference schema {reference_schema} dropped")),
                    Err(error) => outcome.errors.push(format!(
                        "drop reference schema {reference_schema}: {error:#}"
                    )),
                }
                stop_connection_recorded(
                    Some(client),
                    Some(task),
                    "cleanup reference",
                    &mut outcome,
                )
                .await;
            }
            None => outcome.errors.push(format!(
                "reference schema {reference_schema} not dropped: no cleanup connection"
            )),
        }

        if let Some(temp_dir) = self.temp_dir.take() {
            let path = temp_dir.path().to_path_buf();
            match temp_dir.close() {
                Ok(()) => outcome
                    .resources
                    .push(format!("temporary directory {} removed", path.display())),
                Err(error) => outcome.errors.push(format!(
                    "remove temporary directory {}: {error}",
                    path.display()
                )),
            }
        }

        if let Some(fixture) = self.tpch_fixture.take() {
            let retain = fixture.manifest.is_some() && !fixture.drop_on_cleanup;
            if !retain {
                // Never remove persisted files while metadata may still point
                // at them.  A validated reused fixture has namespace_created
                // set; a failed pre-validation reuse has it false and keeps
                // the directory.
                let namespace_ready = if self.namespace_created {
                    own_namespace_reclaimed
                } else {
                    fixture.manifest.is_none()
                };
                if namespace_ready {
                    match std::fs::remove_dir_all(&fixture.root) {
                        Ok(()) => outcome.resources.push(format!(
                            "persistent fixture directory {} removed",
                            fixture.root.display()
                        )),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => outcome.errors.push(format!(
                            "remove persistent fixture directory {}: {error}",
                            fixture.root.display()
                        )),
                    }
                } else {
                    outcome.errors.push(format!(
                        "persistent fixture directory {} kept: metadata namespace was not reclaimed",
                        fixture.root.display()
                    ));
                }
            }
        }

        outcome
    }

    /// Clean a persistent TPC-H fixture namespace without dropping its
    /// fixture tables: drop every benchmark/derived table and its warehouse
    /// directory, then verify only the retained fixture metadata remains.
    async fn retain_persistent_namespace(
        &self,
        metadata: Option<&Client>,
        namespace: String,
        protected: Vec<String>,
        outcome: &mut CleanupOutcome,
    ) {
        let Some(client) = metadata else {
            outcome.errors.push(format!(
                "persistent fixture namespace {namespace} was not cleaned: no cleanup connection"
            ));
            return;
        };
        let rows = match state::namespace_table_records(client, &namespace).await {
            Ok(rows) => rows,
            Err(error) => {
                outcome.errors.push(format!(
                    "list persistent fixture tables in {namespace}: {error:#}"
                ));
                return;
            }
        };
        let mut protected_ids = Vec::new();
        let mut missing = Vec::new();
        for name in &protected {
            match rows.iter().find(|(_, table_name, _)| table_name == name) {
                Some((table_id, _, _)) => protected_ids.push(table_id.clone()),
                None => missing.push(name.clone()),
            }
        }
        if !missing.is_empty() {
            outcome.errors.push(format!(
                "persistent fixture namespace {namespace} is missing fixture table(s): {}",
                missing.join(", ")
            ));
        }
        let mut non_fixture_ids = Vec::new();
        let mut dropped = 0_usize;
        let mut cleaned = true;
        let ivm_runtime = match state::ivm_runtime(&self.meta).await {
            Ok(runtime) => Some(runtime),
            Err(error) => {
                cleaned = false;
                outcome.errors.push(format!(
                    "create IVM runtime for {namespace} cleanup: {error:#}"
                ));
                None
            }
        };
        for (table_id, table_name, table_path) in &rows {
            if protected.iter().any(|name| name == table_name) {
                continue;
            }
            non_fixture_ids.push(table_id.clone());
            if let Some(runtime) = &ivm_runtime {
                if let Err(error) = state::drop_ivm_views_for_target(
                    runtime, &self.meta, &namespace, table_name, true,
                )
                .await
                {
                    cleaned = false;
                    outcome.errors.push(format!(
                        "drop IVM metadata for {namespace}.{table_name}: {error:#}"
                    ));
                    continue;
                }
            } else {
                continue;
            }
            let meta = Arc::clone(&self.meta);
            let drop_result = bounded(CLEANUP_TIMEOUT, "drop metadata table", async {
                meta.delete_table_by_table_id_cascade(table_id, table_path)
                    .await
                    .map_err(|error| format!("{error:?}"))
            })
            .await;
            match drop_result {
                Ok(()) => {
                    outcome
                        .resources
                        .push(format!("metadata table {namespace}.{table_name} dropped"));
                    let directory = PathBuf::from(
                        table_path
                            .strip_prefix("file://")
                            .unwrap_or(table_path.as_str()),
                    );
                    if !directory.starts_with(&self.warehouse_dir) {
                        cleaned = false;
                        outcome.errors.push(format!(
                            "table directory {} is outside persistent fixture warehouse {}",
                            directory.display(),
                            self.warehouse_dir.display()
                        ));
                    } else {
                        match std::fs::remove_dir_all(&directory) {
                            Ok(()) => {}
                            Err(error)
                                if error.kind() == std::io::ErrorKind::NotFound => {}
                            Err(error) => {
                                cleaned = false;
                                outcome.errors.push(format!(
                                    "remove table directory {}: {error}",
                                    directory.display()
                                ));
                            }
                        }
                    }
                    dropped += 1;
                }
                Err(error) => {
                    cleaned = false;
                    outcome.errors.push(format!(
                        "drop metadata table {namespace}.{table_name}: {error}"
                    ));
                }
            }
        }
        match state::non_fixture_namespace_residue(
            client,
            &namespace,
            &protected_ids,
            &non_fixture_ids,
        )
        .await
        {
            Ok(residue) if residue.is_empty() => {}
            Ok(residue) => {
                cleaned = false;
                outcome.errors.push(format!(
                    "non-fixture metadata rows remain in persistent fixture namespace {namespace}: {residue}"
                ));
            }
            Err(error) => {
                cleaned = false;
                outcome.errors.push(format!(
                    "count non-fixture metadata residue in {namespace}: {error:#}"
                ));
            }
        }
        if cleaned && missing.is_empty() {
            outcome.resources.push(format!(
                "persistent fixture namespace {namespace} retained with {} fixture table(s) and {dropped} non-fixture table(s) dropped",
                protected.len()
            ));
        }
    }

    /// Drop every table of `namespace`, then delete the namespace row only if
    /// every step succeeded and no row of its tables remains.
    ///
    /// Otherwise the namespace is kept and the run fails. Deleting it would
    /// leave rows whose `table_namespace` names a namespace that no longer
    /// exists, which anything that lists namespaces then misses. A table whose
    /// `table_info` row is already gone gets no drop attempt (the listing
    /// reads `table_info`), so only the residue count catches its name, path,
    /// partition and commit rows. `recorded` holds the ids the suite captured;
    /// a table dropped mid-run is found only through them.
    async fn reclaim_namespace(
        &self,
        metadata: Option<&Client>,
        namespace: String,
        mut tables: Vec<String>,
        recorded: Vec<String>,
        outcome: &mut CleanupOutcome,
    ) -> bool {
        let mut reclaimed = metadata.is_some();
        let mut table_ids = Vec::new();
        if let Some(client) = metadata {
            match state::namespace_table_ids(client, &namespace).await {
                Ok(ids) => table_ids = ids,
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "list metadata table ids for {namespace}: {error:#}"
                    ));
                }
            }
            match state::namespace_table_names(client, &namespace).await {
                Ok(remaining) => tables.extend(remaining),
                Err(error) => {
                    reclaimed = false;
                    outcome
                        .errors
                        .push(format!("list metadata tables for {namespace}: {error:#}"));
                }
            }
        }
        table_ids.extend(recorded);
        table_ids.sort();
        table_ids.dedup();
        tables.sort();
        tables.dedup();
        let ivm_runtime = if metadata.is_some() {
            match state::ivm_runtime(&self.meta).await {
                Ok(runtime) => Some(runtime),
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "create IVM runtime for {namespace} cleanup: {error:#}"
                    ));
                    None
                }
            }
        } else {
            None
        };
        for table in tables {
            if let Some(runtime) = &ivm_runtime {
                match state::drop_ivm_views_for_target(
                    runtime, &self.meta, &namespace, &table, true,
                )
                .await
                {
                    Ok(_) => {}
                    Err(error) => {
                        reclaimed = false;
                        outcome.errors.push(format!(
                            "drop IVM metadata for {namespace}.{table}: {error:#}"
                        ));
                        continue;
                    }
                }
            } else {
                reclaimed = false;
                continue;
            }
            match self
                .meta
                .get_table_info_by_table_name(&table, &namespace)
                .await
            {
                Ok(None) => {
                    outcome.resources.push(format!(
                        "metadata table {namespace}.{table} already dropped with its IVM derived state"
                    ));
                    continue;
                }
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "look up metadata table {namespace}.{table}: {error:?}"
                    ));
                    continue;
                }
                Ok(Some(_)) => {}
            }
            let meta = Arc::clone(&self.meta);
            match bounded(CLEANUP_TIMEOUT, "drop metadata table", async {
                meta.drop_table(&table, &namespace)
                    .await
                    .map_err(|error| format!("{error:?}"))
            })
            .await
            {
                Ok(()) => outcome
                    .resources
                    .push(format!("metadata table {namespace}.{table} dropped")),
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "drop metadata table {namespace}.{table}: {error:#}"
                    ));
                }
            }
        }
        if let Some(client) = metadata {
            match state::namespace_custom_tables(client, &namespace).await {
                Ok(rows) => {
                    for (table_id, table_path) in rows {
                        let meta = Arc::clone(&self.meta);
                        let table_id_for_log = table_id.clone();
                        match bounded(
                            CLEANUP_TIMEOUT,
                            "drop custom-schema table",
                            async move {
                                meta.delete_table_by_table_id_cascade(
                                    &table_id,
                                    &table_path,
                                )
                                .await
                                .map_err(|error| format!("{error:?}"))
                            },
                        )
                        .await
                        {
                            Ok(()) => outcome.resources.push(format!(
                                "custom-schema table {namespace}.{table_id_for_log} dropped"
                            )),
                            Err(error) => {
                                reclaimed = false;
                                outcome.errors.push(format!(
                                    "drop custom-schema table {namespace}.{table_id_for_log}: {error:#}"
                                ));
                            }
                        }
                    }
                }
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "list custom-schema tables for {namespace}: {error:#}"
                    ));
                }
            }
        }
        if let Some(client) = metadata {
            match state::namespace_residue(client, &namespace, &table_ids).await {
                Ok(residue) if residue.is_empty() => outcome.resources.push(format!(
                    "metadata rows of {namespace} and its {} table ids=0",
                    table_ids.len()
                )),
                Ok(residue) => {
                    reclaimed = false;
                    outcome
                        .errors
                        .push(format!("metadata rows remain for {namespace}: {residue}"));
                }
                Err(error) => {
                    reclaimed = false;
                    outcome.errors.push(format!(
                        "count metadata residue for {namespace}: {error:#}"
                    ));
                }
            }
        }
        if !reclaimed {
            outcome.errors.push(format!(
                "metadata namespace {namespace} kept: its tables were not all dropped and verified"
            ));
            return false;
        }
        let meta = Arc::clone(&self.meta);
        match bounded(CLEANUP_TIMEOUT, "delete metadata namespace", async {
            meta.delete_namespace_by_namespace(&namespace)
                .await
                .map_err(|error| format!("{error:?}"))
        })
        .await
        {
            Ok(()) => {
                outcome
                    .resources
                    .push(format!("metadata namespace {namespace} deleted"));
                true
            }
            Err(error) => {
                outcome
                    .errors
                    .push(format!("delete metadata namespace {namespace}: {error:#}"));
                false
            }
        }
    }
}

/// One child process with an explicit reaping state.
struct ChildGuard {
    child: Option<Child>,
    pid: u32,
    exit: Option<ExitStatus>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        let pid = child.id();
        Self {
            child: Some(child),
            pid,
            exit: None,
        }
    }

    /// Non-blocking exit check that remembers the status for cleanup proof.
    fn poll_exit(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if let Some(status) = self.exit {
            return Ok(Some(status));
        }
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        match child.try_wait()? {
            Some(status) => {
                self.exit = Some(status);
                Ok(Some(status))
            }
            None => Ok(None),
        }
    }

    fn terminate(&mut self) -> std::result::Result<ExitStatus, String> {
        if let Some(status) = self.exit {
            self.child.take();
            return Ok(status);
        }
        let mut child = match self.child.take() {
            Some(child) => child,
            None => return Err("child handle was already taken".to_string()),
        };
        match child.try_wait() {
            Ok(Some(status)) => {
                self.exit = Some(status);
                return Ok(status);
            }
            Ok(None) => {}
            Err(error) => {
                self.child = Some(child);
                return Err(format!("try_wait: {error}"));
            }
        }
        let _ = child.kill();
        match child.wait() {
            Ok(status) => {
                self.exit = Some(status);
                Ok(status)
            }
            Err(error) => {
                self.child = Some(child);
                Err(format!("wait after kill: {error}"))
            }
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.exit.is_some() {
            return;
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[derive(Default)]
struct CleanupOutcome {
    pid: Option<u32>,
    reaped: bool,
    exit: Option<ExitStatus>,
    ports_free: Vec<(String, u16, bool)>,
    resources: Vec<String>,
    errors: Vec<String>,
}

impl CleanupOutcome {
    fn proof(&self) -> String {
        let mut proof = String::from("cleanup proof: ");
        match self.pid {
            Some(pid) => proof.push_str(&format!(
                "child pid={pid} reaped={} exit={}",
                self.reaped,
                self.exit
                    .as_ref()
                    .map(|status| status.to_string())
                    .unwrap_or_else(|| "unknown".to_string())
            )),
            None => proof.push_str("child=none reaped=true"),
        }
        proof.push_str("; ports=[");
        for (index, (label, port, released)) in self.ports_free.iter().enumerate() {
            if index > 0 {
                proof.push_str(", ");
            }
            proof.push_str(&format!("{label}:{port} released={released}"));
        }
        proof.push_str("]; resources=[");
        proof.push_str(&self.resources.join("; "));
        proof.push(']');
        if !self.errors.is_empty() {
            proof.push_str("; cleanup_errors=[");
            proof.push_str(&self.errors.join("; "));
            proof.push(']');
        }
        proof
    }
}

fn failure(primary: String, cleanup: &CleanupOutcome, logs: &str) -> anyhow::Error {
    let proof = cleanup.proof();
    eprintln!("sql-compat failure: {primary}");
    eprintln!("{proof}");
    if !logs.trim().is_empty() {
        eprintln!("postgres-lakesoul log tail:\n{logs}");
    }
    let mut message = format!("{primary}\n{proof}");
    if !logs.trim().is_empty() {
        message.push_str(&format!("\nserver log tail:\n{logs}"));
    }
    anyhow!(message)
}

enum ReadinessFailure {
    Retry(String),
    Fatal(String),
}

async fn readiness(client: &Client) -> std::result::Result<(), ReadinessFailure> {
    let sql = "SELECT 1";
    let messages = bounded(
        OPERATION_TIMEOUT,
        "readiness protocol query",
        client.simple_query(sql),
    )
    .await
    .map_err(|error| ReadinessFailure::Retry(format!("{error:#}")))?;
    let rows = simple_rows(&messages);
    if rows != 1 {
        return Err(ReadinessFailure::Fatal(format!(
            "{sql}: expected 1 row, got {rows}"
        )));
    }

    for (sql, expected) in [
        ("SELECT * FROM items", 4_usize),
        ("SELECT * FROM pk_items", 3),
        ("SELECT * FROM empty_items", 0),
    ] {
        let messages = bounded(
            OPERATION_TIMEOUT,
            "readiness fixture query",
            client.simple_query(sql),
        )
        .await
        .map_err(|error| {
            ReadinessFailure::Retry(format!("readiness query {sql} failed: {error:#}"))
        })?;
        let rows = simple_rows(&messages);
        if rows != expected {
            return Err(ReadinessFailure::Fatal(format!(
                "{sql}: expected {expected} rows, got {rows}"
            )));
        }
    }
    Ok(())
}

fn simple_rows(messages: &[tokio_postgres::SimpleQueryMessage]) -> usize {
    messages
        .iter()
        .filter(|message| matches!(message, tokio_postgres::SimpleQueryMessage::Row(_)))
        .count()
}

/// The value of the Prometheus series `name` whose labels include every
/// `labels` pair, scraped from `address`, or `None` when no such series is
/// exported. Other labels (the exporter's global `service` /
/// `service_version`) are ignored.
pub async fn scrape_metric(
    address: SocketAddr,
    name: &str,
    labels: &[(&str, &str)],
) -> Result<Option<f64>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream =
        tokio::time::timeout(OPERATION_TIMEOUT, tokio::net::TcpStream::connect(address))
            .await
            .context("metrics connect timed out")?
            .with_context(|| format!("connect to metrics listener {address}"))?;
    stream
        .write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .await
        .context("send metrics request")?;
    let mut body = String::new();
    tokio::time::timeout(OPERATION_TIMEOUT, stream.read_to_string(&mut body))
        .await
        .context("metrics read timed out")?
        .context("read metrics response")?;
    let wanted: Vec<String> = labels
        .iter()
        .map(|(key, value)| format!("{key}=\"{value}\""))
        .collect();
    body.lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let (metric, series_labels) = match series.split_once('{') {
                Some((metric, rest)) => (metric, rest.strip_suffix('}')?),
                None => (series, ""),
            };
            let present: Vec<&str> = series_labels.split(',').collect();
            (metric == name
                && wanted.iter().all(|label| present.contains(&label.as_str())))
            .then_some(value)
        })
        .map(|value| {
            value
                .trim()
                .parse::<f64>()
                .with_context(|| format!("parse {name} value {value:?}"))
        })
        .transpose()
}

async fn check_metrics(address: SocketAddr) -> std::result::Result<(), String> {
    match tokio::time::timeout(
        Duration::from_millis(750),
        tokio::net::TcpStream::connect(address),
    )
    .await
    {
        Ok(Ok(stream)) => {
            drop(stream);
            Ok(())
        }
        Ok(Err(error)) => Err(format!(
            "metrics listener {address} is unreachable: {error}"
        )),
        Err(_) => Err(format!("metrics listener {address} connect timed out")),
    }
}

fn reference_config_from_env() -> Result<Config> {
    let raw = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY).map_err(
        |error| {
            anyhow!(
                "metadata PostgreSQL configuration is unavailable \
                 (LAKESOUL_PG_URL or lakesoul_home): {error:?}"
            )
        },
    )?;
    Config::from_str(&raw).with_context(|| "parse metadata PostgreSQL configuration")
}

/// The user every harness connection to the LakeSoul server starts as.
pub const LAKE_USER: &str = "sql_compat";

/// Domain of the extra namespace a [`run_jwt_suite`] creates.
pub const JWT_OTHER_DOMAIN: &str = "lakesoul_jwt_suite_other";

/// The two domains a [`run_rbac_suite`] keeps apart.
pub const RBAC_TEAM_A: &str = "lakesoul_rbac_team_a";
pub const RBAC_TEAM_B: &str = "lakesoul_rbac_team_b";

fn lake_config(address: SocketAddr, namespace: &str) -> Config {
    let mut config = Config::new();
    config
        .host("127.0.0.1")
        .port(address.port())
        .user(LAKE_USER)
        .dbname(namespace)
        .connect_timeout(OPERATION_TIMEOUT);
    config
}

/// Signs a LakeSoul token whose `exp` is `now + offset_secs` (negative for a
/// token that has already expired).
fn sign_token(
    jwt: &JwtServer,
    user: &str,
    group: &str,
    offset_secs: i64,
) -> Result<String> {
    let exp = chrono::Utc::now().timestamp() + offset_secs;
    let exp = usize::try_from(exp).context("token expiry before the epoch")?;
    jwt.create_token(&Claims {
        sub: user.to_string(),
        group: group.to_string(),
        exp,
    })
    .map_err(|error| anyhow!("sign token: {error}"))
}

impl StartupState {
    /// Creates `<namespace>_<suffix>` in `domain`, registered for teardown
    /// before anything else can fail.
    async fn create_domain_namespace(
        &mut self,
        suffix: &str,
        domain: &str,
    ) -> Result<()> {
        let namespace = format!("{}_{suffix}", self.namespace);
        self.meta
            .create_namespace(Namespace {
                namespace: namespace.clone(),
                properties: "{}".to_string(),
                comment: "postgres-lakesoul authentication suite".to_string(),
                domain: domain.to_string(),
                creator: String::new(),
            })
            .await
            .map_err(|error| anyhow!("create {namespace}: {error:?}"))?;
        self.extra_namespaces.push((namespace.clone(), Vec::new()));
        self.domain_namespaces.push((domain.to_string(), namespace));
        Ok(())
    }

    /// Adds a fresh token for the configured user when the server requires
    /// one; unchanged otherwise.
    fn authenticated(&self, mut config: Config) -> Result<Config> {
        if let Some(jwt) = &self.jwt {
            let user = config.get_user().unwrap_or(LAKE_USER).to_string();
            config.password(sign_token(jwt, &user, "public", 3600)?);
        }
        Ok(config)
    }
}

async fn connect_pg(config: &Config, label: &str) -> Result<(Client, JoinHandle<()>)> {
    let mut config = config.clone();
    config
        .application_name(label)
        .connect_timeout(OPERATION_TIMEOUT);
    // Keep the driver's typed ErrorResponse (not merely its Display text),
    // so startup rejection cases can distinguish SQLSTATE from transport errors.
    let (client, connection) =
        tokio::time::timeout(OPERATION_TIMEOUT, config.connect(NoTls))
            .await
            .with_context(|| format!("connect to {label} timed out"))?
            .with_context(|| format!("connect to {label}"))?;
    let label = label.to_string();
    let task = tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("sql-compat {label} connection ended: {error}");
        }
    });
    Ok((client, task))
}

async fn stop_connection(client: Option<Client>, task: Option<JoinHandle<()>>) {
    drop(client);
    if let Some(mut task) = task
        && tokio::time::timeout(Duration::from_secs(2), &mut task)
            .await
            .is_err()
    {
        task.abort();
        let _ = task.await;
    }
}

async fn stop_connection_recorded(
    client: Option<Client>,
    task: Option<JoinHandle<()>>,
    label: &str,
    outcome: &mut CleanupOutcome,
) {
    stop_connection(client, task).await;
    outcome.resources.push(format!("{label} connection closed"));
}

async fn configure_session(client: &Client) -> Result<()> {
    for sql in SESSION_SETTINGS {
        bounded(
            OPERATION_TIMEOUT,
            "configure session",
            client.batch_execute(sql),
        )
        .await
        .with_context(|| format!("configure session with {sql}"))?;
    }
    Ok(())
}

async fn reference_execute(client: &Client, sql: &str) -> Result<()> {
    bounded(
        OPERATION_TIMEOUT,
        "reference fixture SQL",
        client.batch_execute(sql),
    )
    .await
    .with_context(|| format!("reference fixture SQL failed: {sql}"))
}

async fn reference_row_count(client: &Client, sql: &str) -> Result<usize> {
    bounded(
        OPERATION_TIMEOUT,
        "reference fixture query",
        client.simple_query(sql),
    )
    .await
    .map(|messages| simple_rows(&messages))
    .with_context(|| format!("reference fixture query failed: {sql}"))
}

pub(crate) async fn management_execute(
    context: &SessionContext,
    sql: &str,
) -> Result<()> {
    bounded(OPERATION_TIMEOUT, "management SQL", async {
        let frame = context.sql(sql).await.map_err(|error| error.to_string())?;
        frame
            .collect()
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    })
    .await
    .with_context(|| format!("management SQL failed: {sql}"))
}

async fn management_row_count(
    context: &SessionContext,
    namespace: &str,
    table: &str,
) -> Result<usize> {
    let sql = format!("SELECT * FROM lakesoul.{namespace}.{table}");
    bounded(OPERATION_TIMEOUT, "management fixture query", async {
        let frame = context.sql(&sql).await.map_err(|error| error.to_string())?;
        frame.collect().await.map_err(|error| error.to_string())
    })
    .await
    .map(|batches| batches.iter().map(|batch| batch.num_rows()).sum())
    .with_context(|| format!("management fixture query failed: {sql}"))
}

/// Prove the primary-key fixture really spans two published versions and both
/// files exist on disk, using metadata rather than the read-only server.
async fn prove_pk_two_commits(meta: &MetaDataClient, namespace: &str) -> Result<()> {
    let table = bounded(OPERATION_TIMEOUT, "read pk_items table metadata", async {
        meta.get_table_info_by_table_name("pk_items", namespace)
            .await
            .map_err(|error| format!("{error:?}"))
    })
    .await?
    .ok_or_else(|| anyhow!("metadata has no pk_items table in namespace {namespace}"))?;
    ensure!(
        table.table_namespace == namespace,
        "pk_items metadata namespace is {}, expected {namespace}",
        table.table_namespace
    );

    let partitions = bounded(OPERATION_TIMEOUT, "read pk_items partitions", async {
        meta.get_all_partition_info(&table.table_id)
            .await
            .map_err(|error| format!("{error:?}"))
    })
    .await?;
    let commits: usize = partitions
        .iter()
        .map(|partition| partition.snapshot.len())
        .sum();
    ensure!(
        commits >= 2,
        "pk_items metadata holds {commits} commit version(s); the fixture must span at least two"
    );

    let files = bounded(OPERATION_TIMEOUT, "read pk_items data files", async {
        meta.get_data_files_by_table_name("pk_items", namespace)
            .await
            .map_err(|error| format!("{error:?}"))
    })
    .await?;
    ensure!(
        files.len() >= 2,
        "pk_items exposes {} active file(s); two independent commits must produce at least two",
        files.len()
    );
    for file in &files {
        let local: &Path = file
            .strip_prefix("file://")
            .map_or_else(|| Path::new(file), |path| Path::new(path));
        ensure!(
            local.is_absolute(),
            "pk_items metadata path is not a local absolute path: {file}"
        );
        ensure!(
            local.exists(),
            "pk_items metadata points at missing file: {file}"
        );
    }
    eprintln!(
        "fixture proof: pk_items commits={commits} active_files={} existing-local-parquet=true",
        files.len()
    );
    Ok(())
}

fn ensure_eq(what: &str, actual: usize, expected: usize) -> Result<()> {
    ensure!(
        actual == expected,
        "{what}: expected {expected} row(s), got {actual}"
    );
    Ok(())
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Bound one future and turn both timeouts and errors into `anyhow` errors
/// with the operation name attached.
async fn bounded<F, T, E>(limit: Duration, what: &str, future: F) -> Result<T>
where
    F: Future<Output = std::result::Result<T, E>>,
    E: std::fmt::Display,
{
    match tokio::time::timeout(limit, future).await {
        Err(_) => bail!("{what}: timed out after {limit:?}"),
        Ok(Err(error)) => bail!("{what}: {error}"),
        Ok(Ok(value)) => Ok(value),
    }
}
