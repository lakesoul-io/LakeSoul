// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL transaction blocks for the LakeSoul front end.
//!
//! `BEGIN` opens a connection-local [`TransactionState`]. Statements inside the
//! block run as they do outside it, except that a write stages its files in the
//! block instead of publishing them: the writer hands them to the block's sink,
//! nothing becomes visible, and `COMMIT` publishes every staged write in one
//! metadata transaction. Table DDL is staged the same way, with a
//! connection-local catalog overlay for later statements. `ROLLBACK` (and any
//! ending that publishes nothing) deletes the staged files.
//!
//! This hook replaces the upstream `TransactionStatementHook`, which only flips
//! pgwire's transaction status. The differences are the ones PostgreSQL clients
//! observe:
//!
//! * a failing `COMMIT` ends the block - the connection reports `I`, not `E`,
//!   so the next statement runs instead of failing with `25P02`;
//! * every portal is destroyed when the block ends, so a named portal created
//!   inside the block cannot execute its plan afterwards, and `ROLLBACK TO
//!   SAVEPOINT` destroys the ones created after the savepoint
//!   ([`PortalLifetimes`]);
//! * savepoints snapshot the block's staged state; `ROLLBACK TO SAVEPOINT`
//!   truncates it and recovers a failed block. `COMMIT`/`ROLLBACK AND CHAIN`
//!   and `DISCARD ALL` inside a block are still refused with PostgreSQL's
//!   SQLSTATEs instead of reaching DataFusion;
//! * the block's statements read their own staged writes: a scan appends them
//!   to the published snapshot as its newest versions, so a later statement
//!   sees an earlier one's rows and validates its keys against them;
//! * the transactional session settings ([`crate::transaction_settings`]) are
//!   snapshotted at `BEGIN` and at each `SAVEPOINT`: `ROLLBACK`, a failed
//!   block's `COMMIT` and `ROLLBACK TO SAVEPOINT` restore them, and `COMMIT`
//!   ends every `SET LOCAL` override.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, ParamValues};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    DiscardObject, Expr, Set, Statement, TransactionAccessMode, TransactionMode,
    UtilityOption, visit_expressions,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use futures::FutureExt;
use lakesoul_datafusion::catalog::LakeSoulProviderOptions;
use lakesoul_datafusion::write_mode::{
    LakeSoulDeferredCommit, StagedWrite, StagedWriteSink, WriteViolation,
};
use lakesoul_metadata::{
    LakeSoulMetaDataError, MetaDataClientRef, TransactionTableCommit,
};
use lakesoul_metadata_proto::entity::{CommitOp, FileOp};
use pgwire::api::ClientInfo;
use pgwire::api::portal::{Portal, PortalExecutionState};
use pgwire::api::results::{Response, Tag};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::response::TransactionStatus;
use tokio_postgres::error::SqlState;
use tracing::{debug, warn};

use crate::ddl_transaction::{DdlChanges, PendingAcl, PendingCatalog};
use crate::pg_error::{metadata_sqlstate, sqlstate_error, user_error};
use crate::server::ConnectionSession;
use crate::session::PgSession;
use crate::transaction_settings::{BlockSettings, ConnectionSettingsState, SettingsMark};

/// How long a `COMMIT` with an unknown outcome waits for the catalog reload of
/// its DDL before answering (see `reload_after_unknown_ddl`).
const UNKNOWN_DDL_RELOAD_WAIT: Duration = Duration::from_secs(1);

/// Transaction block gauges and outcome counter, as exported to Prometheus.
const OPEN_TRANSACTIONS: &str = "lakesoul_open_transactions";
const STAGED_FILES: &str = "lakesoul_staged_files";
const COMMITS_TOTAL: &str = "lakesoul_transaction_commits_total";

/// Every series of `lakesoul_transaction_commits_total`: the four ways a block
/// ends in [`LakeSoulTransactionHook::respond`].
const COMMIT_OUTCOMES: [&str; 4] = ["commit", "rollback", "failure", "unknown"];

/// The GUC that bounds how long a block may sit idle between statements.
pub(crate) const IDLE_TIMEOUT_PARAMETER: &str = "idle_in_transaction_session_timeout";

/// `25P03 idle_in_transaction_session_timeout` (not a pgwire `SqlState`
/// constant).
const IDLE_TIMEOUT_SQLSTATE: &str = "25P03";

/// PostgreSQL's `FATAL 25P03`, which closes the connection after the message.
fn idle_timeout_error() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "FATAL".to_string(),
        IDLE_TIMEOUT_SQLSTATE.to_string(),
        "terminating connection due to idle-in-transaction timeout".to_string(),
    )))
}

/// The largest value PostgreSQL accepts for an integer GUC (`INT_MAX`).
const MAX_TIMEOUT_MILLIS: u64 = i32::MAX as u64;

/// Parses a PostgreSQL time value (bare milliseconds, `ms`, `us`, `s`, `min`,
/// `h`, `d`) into milliseconds; `0` disables the timeout.
///
/// As in PostgreSQL, unit names are case-sensitive and the result must fit an
/// `int` (at most `INT_MAX` milliseconds); anything else is `None`, which
/// every caller reports as `22023`.
pub(crate) fn parse_timeout_millis(raw: &str) -> Option<u64> {
    let text = raw.trim();
    let (number, factor) = if let Some(value) = text.strip_suffix("ms") {
        (value, 1.0)
    } else if let Some(value) = text.strip_suffix("us") {
        (value, 0.001)
    } else if let Some(value) = text.strip_suffix("min") {
        (value, 60_000.0)
    } else if let Some(value) = text.strip_suffix('s') {
        (value, 1000.0)
    } else if let Some(value) = text.strip_suffix('h') {
        (value, 3_600_000.0)
    } else if let Some(value) = text.strip_suffix('d') {
        (value, 86_400_000.0)
    } else {
        (text, 1.0)
    };
    let number: f64 = number.trim().parse().ok()?;
    if !number.is_finite() || number < 0.0 {
        return None;
    }
    let millis = (number * factor).round();
    (millis <= MAX_TIMEOUT_MILLIS as f64).then_some(millis as u64)
}

/// The value as PostgreSQL displays a millisecond GUC: `0`, or the largest
/// unit (`d`, `h`, `min`, `s`, `ms`) that divides it exactly, so `5000` shows
/// as `5s` and `100` as `100ms`.
pub(crate) fn format_timeout_millis(millis: u64) -> String {
    if millis == 0 {
        return "0".to_string();
    }
    const UNITS: [(u64, &str); 5] = [
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "min"),
        (1_000, "s"),
        (1, "ms"),
    ];
    let (size, unit) = UNITS
        .into_iter()
        .find(|(size, _)| millis.is_multiple_of(*size))
        .unwrap_or((1, "ms"));
    format!("{}{unit}", millis / size)
}

/// Seeds the connection's `idle_in_transaction_session_timeout` default from
/// its startup packet: a direct startup parameter, or `-c name=value` in the
/// libpq `options` string. `SHOW`, `RESET` and the timeout check then all see
/// it, as in PostgreSQL. An invalid value is PostgreSQL's `FATAL 22023`.
pub(crate) fn apply_startup_idle_timeout(
    parameters: &crate::pg_settings::PgParameters,
    metadata: &std::collections::HashMap<String, String>,
) -> PgWireResult<()> {
    let raw = metadata.get(IDLE_TIMEOUT_PARAMETER).cloned().or_else(|| {
        metadata.get("options").and_then(|options| {
            crate::read_only::libpq_option(IDLE_TIMEOUT_PARAMETER, options)
        })
    });
    let Some(raw) = raw else {
        return Ok(());
    };
    let millis = parse_timeout_millis(&raw).ok_or_else(|| {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "FATAL".to_string(),
            "22023".to_string(),
            format!(
                "invalid value for parameter \"{IDLE_TIMEOUT_PARAMETER}\": \"{raw}\""
            ),
        )))
    })?;
    parameters.set_default(IDLE_TIMEOUT_PARAMETER, &format_timeout_millis(millis));
    Ok(())
}

/// Exports the transaction metrics at zero, so the first block shows up in
/// `increase()`. Call once at startup, after installing the metrics recorder.
pub fn register_metrics() {
    metrics::describe_gauge!(
        OPEN_TRANSACTIONS,
        "Transaction blocks open on connections of this server"
    );
    metrics::describe_gauge!(
        STAGED_FILES,
        "Files staged by open transaction blocks and not yet published"
    );
    metrics::describe_counter!(
        COMMITS_TOTAL,
        "Transaction blocks ended, grouped by outcome"
    );
    metrics::gauge!(OPEN_TRANSACTIONS).set(0.0);
    metrics::gauge!(STAGED_FILES).set(0.0);
    for outcome in COMMIT_OUTCOMES {
        metrics::counter!(COMMITS_TOTAL, "outcome" => outcome).increment(0);
    }
}

/// The open-block and staged-file gauges, owned by the block state.
///
/// A block ends on commit, rollback, a failed publication, a cancel, a
/// connection drop or the stale-block reconcile. The decrement lives in this
/// owner's `Drop` rather than at those call sites: whatever path drops the
/// state releases exactly what it added, once.
#[derive(Debug)]
struct BlockGauges {
    /// Files the block holds and has reported on the gauge.
    staged_files: usize,
}

impl BlockGauges {
    fn opened() -> Self {
        metrics::gauge!(OPEN_TRANSACTIONS).increment(1.0);
        Self { staged_files: 0 }
    }

    fn staged_files(&self) -> usize {
        self.staged_files
    }

    fn add_staged(&mut self, files: usize) {
        self.staged_files += files;
        metrics::gauge!(STAGED_FILES).increment(files as f64);
    }

    /// After `ROLLBACK TO SAVEPOINT`: files staged after the savepoint are no
    /// longer held by the block.
    fn restore_staged(&mut self, files: usize) {
        debug_assert!(files <= self.staged_files, "savepoint staged-file count");
        let released = self.staged_files.saturating_sub(files);
        metrics::gauge!(STAGED_FILES).decrement(released as f64);
        self.staged_files = files;
    }
}

impl Drop for BlockGauges {
    fn drop(&mut self) {
        metrics::gauge!(STAGED_FILES).decrement(self.staged_files as f64);
        metrics::gauge!(OPEN_TRANSACTIONS).decrement(1.0);
    }
}

/// Isolation a block runs under.
///
/// Only `READ COMMITTED` exists: `ReadCommittedOnlyGuard` runs in front of this
/// hook and refuses every stronger level, so the state records what the block
/// actually gets, not what the client asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Isolation {
    ReadCommitted,
}

/// When the open portals of a block were created, and which have completed.
///
/// pgwire's store keeps neither. Only portals created inside the block have a
/// creation number; one that was bound before it is older than any savepoint
/// and gets an entry, with number zero, only once it has completed. An entry
/// goes with its portal, so there are never more of them than portals.
#[derive(Debug, Default)]
pub(crate) struct PortalLifetimes {
    /// The number of the latest portal. It never goes back, so a savepoint can
    /// be rolled back to again after more portals were created.
    latest: u64,
    open: HashMap<String, PortalLifetime>,
}

#[derive(Debug, Default)]
struct PortalLifetime {
    created: u64,
    /// The portal ran a command without rows and cannot run again. pgwire
    /// holds only an empty portal for it.
    completed: bool,
}

impl PortalLifetimes {
    /// A `Bind` or `DECLARE` created the portal `name`, replacing an older one.
    pub(crate) fn create(&mut self, name: &str) {
        self.latest += 1;
        let lifetime = PortalLifetime {
            created: self.latest,
            completed: false,
        };
        self.open.insert(name.to_string(), lifetime);
    }

    /// The command of `name` has run. The portal stays as old as it is.
    pub(crate) fn complete(&mut self, name: &str) {
        self.open.entry(name.to_string()).or_default().completed = true;
    }

    pub(crate) fn is_completed(&self, name: &str) -> bool {
        self.open.get(name).is_some_and(|portal| portal.completed)
    }

    pub(crate) fn close(&mut self, name: &str) {
        self.open.remove(name);
    }

    /// Closes every portal but `running`, the one that executes `CLOSE ALL`.
    pub(crate) fn close_all(&mut self, running: Option<&str>) {
        self.open.retain(|name, _| Some(name.as_str()) == running);
    }

    /// Closes the portals created after number `mark` and returns their names.
    fn close_after(&mut self, mark: u64) -> Vec<String> {
        self.open
            .extract_if(|_, portal| portal.created > mark)
            .map(|(name, _)| name)
            .collect()
    }
}

/// What `ROLLBACK TO SAVEPOINT` leaves to clean up outside the block's lock.
struct RolledBack {
    /// Writes staged after the savepoint, whose files must be deleted.
    discarded: Vec<StagedWrite>,
    settings: ConnectionSettingsState,
    /// Portals created after the savepoint.
    portals: Vec<String>,
}

/// One open transaction block on a connection.
#[derive(Debug)]
pub(crate) struct TransactionState {
    /// The isolation the block runs under.
    pub isolation: Isolation,
    /// The client did not open this block with `BEGIN`: it is the implicit
    /// transaction of a pipeline or of a multi-statement `Query`. `Sync`
    /// commits it and any error rolls it back.
    implicit: bool,
    /// The portals `ROLLBACK TO SAVEPOINT` ends and the completed ones.
    pub portals: PortalLifetimes,
    /// When `BEGIN` opened the block.
    pub started: Instant,
    /// Writes waiting for `COMMIT`, in statement order.
    pub pending: Vec<StagedWrite>,
    /// Table DDL waiting for `COMMIT`.
    pub ddl: DdlChanges,
    /// The block's session-local catalog view.
    pub catalog: PendingCatalog,
    /// Permissions for tables the block created but has not published.
    pub pending_acl: PendingAcl,
    /// Savepoints in creation order; duplicate names resolve to the latest.
    pub savepoints: Vec<Savepoint>,
    /// Connection and identity locks retained by this client block.
    pub metadata: Arc<tokio::sync::Mutex<Option<lakesoul_metadata::MetadataTransaction>>>,
    /// Files the block created, for its limits. Rewrite `Del` operations name
    /// published files and are not counted: the block holds nothing for them.
    /// The count also drives the `lakesoul_staged_files` gauge, so the two
    /// cannot diverge; the gauge and `lakesoul_open_transactions` are owned by
    /// this field and released when the block state drops.
    gauges: BlockGauges,
    /// When the connection last reached a statement boundary of this block.
    /// `idle_in_transaction_session_timeout` is measured from here; see
    /// [`expire_idle_block`].
    pub last_activity: Instant,
    /// Set by `BEGIN READ ONLY` or `SET TRANSACTION READ ONLY`: statements
    /// that change data or schema are refused with `25006`.
    pub read_only: bool,
    /// Byte count of the block's files, for its limits.
    pub staged_bytes: u64,
    /// The transactional session settings at `BEGIN` and the session values
    /// that `SET LOCAL` overrides hide.
    pub settings: BlockSettings,
    /// Temporary tables created in this block; removed by ROLLBACK. The id
    /// distinguishes a table created after an older one of the same name was
    /// dropped in the same block.
    pub temp_created: Vec<(String, uuid::Uuid)>,
    /// Temporary tables dropped in this block; restored by ROLLBACK.
    pub temp_dropped: Vec<Arc<crate::temp_table::TempTableProvider>>,
}

/// One `SAVEPOINT` marker.
#[derive(Debug, Clone)]
pub(crate) struct Savepoint {
    pub name: String,
    /// Length of `TransactionState::pending` at the savepoint.
    pub pending_len: usize,
    pub ddl: DdlChanges,
    pub catalog: PendingCatalog,
    pub pending_acl: PendingAcl,
    pub staged_files: usize,
    pub staged_bytes: u64,
    pub settings: SettingsMark,
    /// The block's access mode at the savepoint: `ROLLBACK TO` restores it,
    /// as PostgreSQL restores `transaction_read_only` with the subtransaction.
    pub read_only: bool,
    /// The number of the latest portal at the savepoint. `RELEASE` needs no
    /// bookkeeping: its portals are later than the enclosing savepoint too.
    latest_portal: u64,
}

impl TransactionState {
    fn new(isolation: Isolation, settings: BlockSettings) -> Self {
        Self {
            isolation,
            implicit: false,
            portals: PortalLifetimes::default(),
            started: Instant::now(),
            pending: Vec::new(),
            ddl: DdlChanges::default(),
            catalog: PendingCatalog::default(),
            pending_acl: PendingAcl::default(),
            savepoints: Vec::new(),
            metadata: Arc::new(tokio::sync::Mutex::new(None)),
            gauges: BlockGauges::opened(),
            last_activity: Instant::now(),
            read_only: false,
            staged_bytes: 0,
            settings,
            temp_created: Vec::new(),
            temp_dropped: Vec::new(),
        }
    }

    /// The marker for a savepoint taken while the connection's settings are
    /// `settings`.
    fn savepoint(&self, name: String, settings: ConnectionSettingsState) -> Savepoint {
        Savepoint {
            name,
            pending_len: self.pending.len(),
            ddl: self.ddl.clone(),
            catalog: self.catalog.clone(),
            pending_acl: self.pending_acl.clone(),
            staged_files: self.gauges.staged_files(),
            staged_bytes: self.staged_bytes,
            settings: self.settings.mark(settings),
            read_only: self.read_only,
            latest_portal: self.portals.latest,
        }
    }

    /// Restore the state captured by the savepoint at `index`; returns what
    /// the caller has to drop and to restore outside the block.
    fn rollback_to(&mut self, index: usize) -> RolledBack {
        let savepoint = self.savepoints[index].clone();
        let discarded = self.pending.split_off(savepoint.pending_len);
        self.ddl = savepoint.ddl;
        self.catalog = savepoint.catalog;
        self.pending_acl = savepoint.pending_acl;
        self.gauges.restore_staged(savepoint.staged_files);
        self.staged_bytes = savepoint.staged_bytes;
        self.read_only = savepoint.read_only;
        let settings = self.settings.rollback_to(&savepoint.settings);
        self.savepoints.truncate(index + 1);
        RolledBack {
            discarded,
            settings,
            portals: self.portals.close_after(savepoint.latest_portal),
        }
    }
}

/// The connection's block, shared with the write path.
///
/// It lives on [`ConnectionSession`] so every hook and the deferred-commit sink
/// see the same state; nothing here holds the session itself, which would be an
/// `Arc` cycle through its `SessionContext`.
pub(crate) type SharedTransaction = Arc<parking_lot::Mutex<Option<TransactionState>>>;

pub(crate) fn shared() -> SharedTransaction {
    Arc::new(parking_lot::Mutex::new(None))
}

/// Opens an implicit transaction block. The block is real (staged writes,
/// settings snapshot, sink) although the client sent no `BEGIN`; the caller
/// ends it with [`finish_implicit_block`] or [`abort_implicit_transaction`].
pub(crate) fn begin_implicit_block(
    session: &ConnectionSession,
    client: &mut dyn HookClient,
) -> PgWireResult<()> {
    let settings = BlockSettings::begin(ConnectionSettingsState::capture(
        &session.session,
        client.metadata(),
    ));
    let mut state = TransactionState::new(LakeSoulTransactionHook::ISOLATION, settings);
    state.implicit = true;
    // Like a `BEGIN` without an access mode, the implicit block starts with
    // the connection's `default_transaction_read_only`.
    state.read_only = default_transaction_read_only(session, &*client);
    *session.transaction.lock() = Some(state);
    install_sink(session);
    client.set_transaction_status(TransactionStatus::Transaction);
    Ok(())
}

/// When an `Execute` outside a transaction opens the implicit transaction of
/// its pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PipelineStart {
    /// Not at all, and it runs at once: a read has nothing to roll back,
    /// transaction control manages its own block, and a resumed portal has
    /// already run.
    No,
    /// Before it runs: `set_config` can be part of a read of any size.
    Now,
    /// Unless `Sync` comes next, which only the next message tells. A write
    /// alone before its `Sync` commits by itself: a block refuses what LakeSoul
    /// cannot stage (`TRUNCATE`, index DDL, foreign tables, some upserts and
    /// `DELETE`s), and its commit does not rebase over a concurrent one.
    UnlessAlone,
}

/// How executing `portal` starts the implicit transaction of a pipeline.
pub(crate) fn pipeline_start(client: &dyn HookClient, portal: &str) -> PipelineStart {
    if client.transaction_status() != TransactionStatus::Idle
        || client
            .session_extensions()
            .get::<ConnectionSession>()
            .is_none()
    {
        return PipelineStart::No;
    }
    let Some(Entry::Value(portal)) = client.portal_store().get_portal(portal) else {
        return PipelineStart::No;
    };
    if !is_unstarted(&portal) {
        return PipelineStart::No;
    }
    match &portal.statement.statement.1 {
        Some((statement, _)) => statement_start(statement),
        None => PipelineStart::No,
    }
}

/// Whether `portal` has not produced a result with rows: it never ran, or its
/// statement completed without any.
pub(crate) fn is_unstarted<S: Clone>(portal: &Portal<S>) -> bool {
    portal
        .state
        .try_lock()
        .is_ok_and(|state| matches!(*state, PortalExecutionState::Initial))
}

fn statement_start(statement: &Statement) -> PipelineStart {
    match statement {
        // COPY opens its own implicit block after resolving the target, before
        // it accepts data. It cannot wait for the next frontend message.
        Statement::Copy { to: false, .. } => PipelineStart::No,
        Statement::Query(_)
        | Statement::Copy { .. }
        | Statement::Explain { .. }
        | Statement::ShowVariable { .. }
            if write_command(statement).is_none() =>
        {
            read_start(statement)
        }
        _ if LakeSoulTransactionHook::claims(statement) => PipelineStart::No,
        _ => PipelineStart::UnlessAlone,
    }
}

/// A read changes state only through the functions it calls: `set_config`, and
/// LakeSoul's own (index, snapshot, subscription and job control), which no
/// block can stage.
fn read_start(statement: &Statement) -> PipelineStart {
    let mut start = PipelineStart::No;
    let _ = visit_expressions(statement, |expr| {
        if let Expr::Function(function) = expr
            && let Some(name) = function.name.0.last().and_then(|part| part.as_ident())
        {
            let name = name.value.to_ascii_lowercase();
            if name.starts_with("lakesoul_") {
                start = PipelineStart::UnlessAlone;
                return ControlFlow::Break(());
            }
            if name == "set_config" {
                start = PipelineStart::Now;
            }
        }
        ControlFlow::Continue(())
    });
    start
}

/// Opens the implicit transaction of a pipeline before its first `Execute`.
pub(crate) async fn begin_pipeline(client: &mut dyn HookClient) -> PgWireResult<()> {
    let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
        return Ok(());
    };
    reconcile(&session, client.transaction_status()).await;
    begin_implicit_block(&session, client)
}

fn in_implicit_block(client: &dyn HookClient) -> bool {
    client
        .session_extensions()
        .get::<ConnectionSession>()
        .is_some_and(|session| {
            let block = session.transaction.lock();
            block.as_ref().is_some_and(|state| state.implicit)
        })
}

/// Commits the implicit block, if one is open. An explicit block stays open.
pub(crate) async fn finish_implicit_block(
    client: &mut dyn HookClient,
) -> PgWireResult<()> {
    if in_implicit_block(client) {
        commit_implicit_block(client).await?;
    }
    Ok(())
}

/// Ends the implicit transaction after an error: its block, if one is open, is
/// rolled back, and every portal goes, even one that was only bound. An
/// explicit block stays open and failed.
pub(crate) async fn abort_implicit_transaction(client: &mut dyn HookClient) {
    if in_implicit_block(client) {
        if let Err(error) = rollback_implicit_block(client).await {
            warn!(%error, "rolling back the implicit transaction failed");
        }
    } else if client.transaction_status() == TransactionStatus::Idle
        && let Some(session) = client.session_extensions().get::<ConnectionSession>()
    {
        LakeSoulTransactionHook::close_portals(&session, client);
    }
}

/// Publishes an implicit transaction without sending a COMMIT tag.
async fn commit_implicit_block(client: &mut dyn HookClient) -> PgWireResult<()> {
    let commit = Statement::Commit {
        chain: false,
        end: false,
        modifier: None,
    };
    let result = LakeSoulTransactionHook::respond(&commit, client).await;
    client.set_transaction_status(TransactionStatus::Idle);
    result.map(|_| ())
}

/// Rolls back an implicit transaction without sending a ROLLBACK tag.
async fn rollback_implicit_block(client: &mut dyn HookClient) -> PgWireResult<()> {
    let rollback = Statement::Rollback {
        chain: false,
        savepoint: None,
    };
    let result = LakeSoulTransactionHook::respond(&rollback, client).await;
    client.set_transaction_status(TransactionStatus::Idle);
    result.map(|_| ())
}

/// Whether the connection is really inside a block.
///
/// The block state and the client's transaction status are written at
/// different moments: pgwire reports a `BEGIN` (and updates the status) only
/// after its response is sent. A send interrupted by a cancel or a deadline
/// therefore leaves a block the client never saw - `ReadyForQuery` says Idle -
/// and nothing may be staged into it. Such a block is not usable: the gates
/// that read this ask about both, and the next `BEGIN` replaces it.
pub(crate) fn is_open(session: &ConnectionSession, status: TransactionStatus) -> bool {
    status != TransactionStatus::Idle && session.transaction.lock().is_some()
}

/// Collects one block's staged writes on its connection.
struct BlockSink {
    transaction: SharedTransaction,
    limits: crate::limits::Limits,
}

#[async_trait]
impl StagedWriteSink for BlockSink {
    async fn lock_table(
        &self,
        client: &MetaDataClientRef,
        table: &lakesoul_metadata_proto::entity::TableInfo,
    ) -> DataFusionResult<()> {
        let (metadata, savepoint_count, original) = {
            let block = self.transaction.lock();
            let state = block.as_ref().ok_or_else(|| {
                DataFusionError::Execution(
                    "transaction ended before table access".to_owned(),
                )
            })?;
            // Block DDL is keyed by schema-qualified name; the provider's
            // table_info only carries the bare name.
            let key = crate::ddl_transaction::pending_key(
                lakesoul_metadata::pg_schema_of(table),
                &table.table_name,
            );
            if state
                .ddl
                .creates
                .get(&key)
                .is_some_and(|create| create.table_info.table_id == table.table_id)
            {
                // This table has no published metadata row yet.
                return Ok(());
            }
            let original = state
                .ddl
                .alters
                .get(&key)
                .filter(|alter| &alter.final_info == table)
                .map(|alter| alter.expected.clone());
            (
                Arc::clone(&state.metadata),
                state.savepoints.len(),
                original,
            )
        };
        let mut transaction = metadata.lock().await;
        if transaction.is_none() {
            *transaction = Some(client.table_transaction().await);
        }
        transaction
            .as_mut()
            .unwrap()
            .lock_table(original.as_ref().unwrap_or(table), savepoint_count)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))
    }

    fn stage(&self, write: StagedWrite) -> DataFusionResult<()> {
        let mut block = self.transaction.lock();
        let Some(state) = block.as_mut() else {
            return Err(DataFusionError::Execution(
                "the transaction block ended while the statement was writing".to_string(),
            ));
        };
        // Count only the files the block created: a rewrite's `Del`
        // operations name published files, which the block does not hold and
        // must never delete.
        let mut files = 0usize;
        let mut bytes = 0u64;
        for commit in &write.data_commits {
            for file in &commit.file_ops {
                if file.file_op() == FileOp::Add {
                    files += 1;
                    bytes += file.size.max(0) as u64;
                }
            }
        }
        // The block holds unreferenced files until `COMMIT`: bound both count
        // and size, so an open block cannot fill the warehouse.
        let over_files = self.limits.max_staged_files_per_transaction > 0
            && state.gauges.staged_files() + files
                > self.limits.max_staged_files_per_transaction;
        let over_bytes = self.limits.max_staged_bytes_per_transaction > 0
            && state.staged_bytes + bytes
                > self.limits.max_staged_bytes_per_transaction as u64;
        if over_files || over_bytes {
            let (what, limit) = if over_files {
                ("files", self.limits.max_staged_files_per_transaction as u64)
            } else {
                ("bytes", self.limits.max_staged_bytes_per_transaction as u64)
            };
            metrics::counter!(
                crate::limits::STAGED_LIMIT_REJECTED_TOTAL,
                "resource" => what.to_string()
            )
            .increment(1);
            return Err(DataFusionError::External(Box::new(
                WriteViolation::StagedLimit {
                    what: what.to_string(),
                    limit,
                },
            )));
        }
        state.gauges.add_staged(files);
        state.staged_bytes += bytes;
        state.pending.push(write);
        Ok(())
    }

    fn has_staged_writes(&self) -> bool {
        let block = self.transaction.lock();
        block
            .as_ref()
            .is_some_and(|state| !state.pending.is_empty())
    }

    /// The block's staged commits for one table: a scan inside the block reads
    /// them as the newest versions, so a later statement sees what an earlier
    /// one wrote (and validates its keys against it).
    fn staged_commits(
        &self,
        table_id: &str,
    ) -> Vec<lakesoul_metadata_proto::entity::DataCommitInfo> {
        let block = self.transaction.lock();
        let Some(state) = block.as_ref() else {
            return Vec::new();
        };
        state
            .pending
            .iter()
            .filter(|write| write.table_info.table_id == table_id)
            .flat_map(|write| write.data_commits.iter().cloned())
            .collect()
    }
}

/// The session's deferred-commit handle, if this session has one.
fn deferred_commit(session: &ConnectionSession) -> Option<Arc<LakeSoulDeferredCommit>> {
    session
        .session
        .context
        .state()
        .config()
        .get_extension::<LakeSoulDeferredCommit>()
}

/// Routes the block's writes into its own state.
fn install_sink(session: &ConnectionSession) {
    if let Some(handle) = deferred_commit(session) {
        handle.set(Arc::new(BlockSink {
            transaction: Arc::clone(&session.transaction),
            limits: session.limits,
        }));
    }
}

fn clear_sink(session: &ConnectionSession) {
    if let Some(handle) = deferred_commit(session) {
        handle.clear();
    }
}

/// Owns the files a block created until the block's publication outcome is
/// known.
///
/// A `COMMIT` can be cancelled or time out while it waits for the metadata
/// transaction, which drops the statement's future; the block's state is gone
/// by then, so this is the last owner. The destructor deletes the files unless
/// the caller declared them published (or possibly published).
///
/// Only `add` operations name files the block created. A rewrite's `del`
/// operations name published files that must never be unlinked: older
/// snapshots may still reference them, and GC owns them once no snapshot does.
pub(crate) struct StagedFiles {
    context: SessionContext,
    writes: Option<Vec<StagedWrite>>,
}

impl StagedFiles {
    pub(crate) fn new(context: &SessionContext, writes: Vec<StagedWrite>) -> Self {
        Self {
            context: context.clone(),
            writes: Some(writes),
        }
    }

    /// Disarms the destructor and returns what the files are.
    ///
    /// Called before the publication decides their fate, so an unwind inside
    /// the publication keeps them (GC collects what was never published)
    /// instead of deleting files a committed metadata transaction references.
    /// The caller also needs the writes afterwards: index maintenance runs on
    /// what they describe, after the files stopped being ours to delete.
    pub(crate) fn into_parts(mut self) -> (SessionContext, Vec<StagedWrite>) {
        (self.context.clone(), self.writes.take().unwrap_or_default())
    }

    /// The files are unreferenced: delete them now, and keep the destructor as
    /// the fallback if this future is dropped while the deletion runs.
    async fn discard(mut self) {
        if let Some(writes) = &self.writes
            && !writes.is_empty()
        {
            Self::delete(&self.context, writes).await;
        }
        self.writes = None;
    }

    async fn delete(context: &SessionContext, writes: &[StagedWrite]) {
        if let Err(error) =
            lakesoul_datafusion::write_mode::discard_staged_writes(context, writes).await
        {
            // Unreferenced files are recoverable; a deleted committed file is
            // not, so a failure here is reported and left to the GC.
            warn!(
                %error,
                "could not delete the transaction's staged files; GC will collect them"
            );
        }
    }
}

impl Drop for StagedFiles {
    fn drop(&mut self) {
        let Some(writes) = self.writes.take() else {
            return;
        };
        if writes.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // No runtime to delete on: the files are unreferenced and GC is
            // the backstop.
            return;
        };
        let context = self.context.clone();
        runtime.spawn(async move { StagedFiles::delete(&context, &writes).await });
    }
}

/// Deletes the files of writes whose block ended without deciding their fate.
///
/// The last owner: a connection closed with an open block, or a block the
/// client never learned about. A failure is logged; GC collects the rest.
pub(crate) async fn discard_staged_files(
    context: &datafusion::prelude::SessionContext,
    writes: Vec<StagedWrite>,
) {
    StagedFiles::delete(context, &writes).await;
}

/// Ends a block the client never learned about, deleting what it staged.
///
/// `BEGIN` installs the block before pgwire reports the transaction, so a send
/// interrupted by a cancel or a deadline leaves a block that `ReadyForQuery`
/// says is not there. The block and its sink are undone at the next statement
/// boundary, before the statement could stage into them.
pub(crate) async fn reconcile(session: &ConnectionSession, status: TransactionStatus) {
    if status != TransactionStatus::Idle {
        return;
    }
    let state = session.transaction.lock().take();
    let Some(state) = state else {
        return;
    };
    warn!("dropping a transaction block the client never learned about");
    clear_sink(session);
    if !state.ddl.is_empty() {
        session.settings.bump();
    }
    rollback_metadata(&state.metadata).await;
    StagedFiles::new(&session.session.context, state.pending)
        .discard()
        .await;
}

/// Applies `idle_in_transaction_session_timeout` at a statement boundary.
///
/// The timeout is lazy: the connection loop is upstream and a hook cannot
/// close the socket, so an idle block is expired when the connection sends
/// its next statement. Its metadata transaction is rolled back and its staged
/// files and temporary tables are removed here, and that statement is answered
/// `FATAL 25P03` (pgwire closes the connection after a fatal response). A
/// client that never sends another message keeps its block - and its files -
/// until it disconnects, where `Drop for ConnectionSession` deletes them.
///
/// Idle time is the wait between statements, as in PostgreSQL, whose timer
/// runs only while the backend waits for the client: the returned
/// [`StatementActivity`] restarts the block's clock when the statement that
/// holds it finishes, so a statement's own run time never counts.
///
/// An implicit block does not expire. PostgreSQL starts the timer when it sends
/// `ReadyForQuery` inside a transaction, so a pipeline that waits for messages
/// before its `Sync` is not idle. An abandoned one keeps its locks and files
/// until its connection ends; "Open pipelines" in the crate README lists what
/// it holds and how to bound that.
pub(crate) async fn expire_idle_block(
    session: &ConnectionSession,
) -> PgWireResult<StatementActivity> {
    let activity = StatementActivity(Arc::clone(&session.transaction));
    let timeout = idle_timeout(session);
    let expired = match (timeout, session.transaction.lock().as_ref()) {
        (Some(timeout), Some(state)) => {
            !state.implicit && state.last_activity.elapsed() > timeout
        }
        _ => false,
    };
    if !expired {
        return Ok(activity);
    }
    warn!(
        parameter = IDLE_TIMEOUT_PARAMETER,
        "a transaction block outlived its idle timeout; terminating the connection"
    );
    let state = session.transaction.lock().take();
    clear_sink(session);
    if let Some(state) = state {
        if !state.ddl.is_empty() {
            session.settings.bump();
        }
        rollback_metadata(&state.metadata).await;
        StagedFiles::new(&session.session.context, state.pending)
            .discard()
            .await;
        rollback_temp_tables(&session.session, &state.temp_created, &state.temp_dropped);
    }
    Err(idle_timeout_error())
}

/// Restarts the idle clock of the connection's block when dropped.
///
/// Held by a statement from its idle check until it finishes: from then on
/// the server is waiting for the client again. A statement that ended the
/// block (`COMMIT`, `ROLLBACK`) finds no block to touch.
#[must_use = "hold it until the statement finishes, so its run time is not idle time"]
pub(crate) struct StatementActivity(SharedTransaction);

impl Drop for StatementActivity {
    fn drop(&mut self) {
        touch(&self.0);
    }
}

/// Restarts the idle clock of the block in `transaction`, if there is one.
fn touch(transaction: &SharedTransaction) {
    if let Some(state) = transaction.lock().as_mut() {
        state.last_activity = Instant::now();
    }
}

/// Restarts the block's idle clock after a message that is part of a running
/// statement, such as `CopyData`: the client is sending, not idle.
pub(crate) fn touch_block_activity(session: &ConnectionSession) {
    touch(&session.transaction);
}

/// The connection's effective `idle_in_transaction_session_timeout` (a `SET`
/// or `set_config` value, else the startup value, else off), if non-zero.
fn idle_timeout(session: &ConnectionSession) -> Option<Duration> {
    let raw = session.session.parameters.get(IDLE_TIMEOUT_PARAMETER)?;
    let millis = parse_timeout_millis(&raw)?;
    (millis > 0).then(|| Duration::from_millis(millis))
}

async fn rollback_metadata(
    metadata: &tokio::sync::Mutex<Option<lakesoul_metadata::MetadataTransaction>>,
) {
    if let Some(transaction) = metadata.lock().await.take()
        && let Err(error) = transaction.rollback().await
    {
        warn!(%error, "metadata transaction rollback failed; connection discarded");
    }
}

/// Undo the block's session-local temporary-table changes.
///
/// Created tables are removed (dropping the provider deletes its directory);
/// dropped tables are put back. Savepoint-level temp rollback is not
/// implemented yet: a `ROLLBACK TO SAVEPOINT` leaves temp tables created after
/// the savepoint in place, and they are cleaned up with the connection.
fn rollback_temp_tables(
    session: &PgSession,
    created: &[(String, uuid::Uuid)],
    dropped: &[Arc<crate::temp_table::TempTableProvider>],
) {
    let Some(temp) = crate::temp_table::temp_catalog(&session.context) else {
        return;
    };
    for (name, _) in created {
        temp.remove(name);
    }
    for provider in dropped {
        // A table created after an older table of the same name was dropped
        // in this block never existed before the block: do not resurrect it.
        if created.iter().any(|(_, id)| *id == provider.id()) {
            continue;
        }
        temp.restore(Arc::clone(provider));
    }
}

/// Release locks on a failed block that has no savepoint to recover to.
/// With savepoints, PostgreSQL rolls back the metadata subtransaction on
/// `ROLLBACK TO`, retaining the locks acquired before that savepoint.
pub(crate) fn abort_metadata(session: &ConnectionSession) {
    let metadata = session
        .transaction
        .lock()
        .as_ref()
        .filter(|state| state.savepoints.is_empty())
        .map(|state| Arc::clone(&state.metadata));
    if let Some(metadata) = metadata {
        if let Ok(mut transaction) = metadata.try_lock() {
            // Dropping the owner cancels any request and rolls back on a
            // connection that will be discarded instead of returned open.
            transaction.take();
        } else if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                rollback_metadata(&metadata).await;
            });
        }
    }
}

/// PostgreSQL transaction statements, answered here instead of upstream.
pub(crate) struct LakeSoulTransactionHook;

impl LakeSoulTransactionHook {
    /// The isolation a block gets: the guard in front of this hook already
    /// refused everything stronger than READ COMMITTED.
    const ISOLATION: Isolation = Isolation::ReadCommitted;

    /// Destroys the block's portals, as PostgreSQL does at a transaction end.
    ///
    /// `pgwire` holds its own reference to the portal of the statement that is
    /// executing, and
    /// [`QueryCancellation::forget_all_portals`] drops that portal's
    /// bookkeeping without ending the statement, which reports its own outcome
    /// once its response is sent.
    ///
    /// [`QueryCancellation::forget_all_portals`]: crate::cancel::QueryCancellation::forget_all_portals
    fn close_portals(session: &ConnectionSession, client: &mut dyn HookClient) {
        client.portal_store().clear_portals();
        session.cancellation.forget_all_portals();
        // Non-holdable cursors do not survive the transaction that declared
        // them. `WITH HOLD` is refused, so the whole store goes.
        crate::cursor::clear(client);
    }

    /// Publishes every staged write and table DDL in one metadata transaction.
    async fn publish(
        namespace: &str,
        writes: &[StagedWrite],
        ddl: &DdlChanges,
        client: &MetaDataClientRef,
        metadata: &tokio::sync::Mutex<Option<lakesoul_metadata::MetadataTransaction>>,
    ) -> Result<(Vec<StagedWrite>, Vec<StagedWrite>), LakeSoulMetaDataError> {
        // Writes against a table the block dropped (or created and dropped
        // again) are never published; their files are deleted by the caller.
        let mut published_writes = Vec::new();
        let mut discarded_writes = Vec::new();
        for write in writes {
            if ddl.is_dropped_id(&write.table_info.table_id) {
                discarded_writes.push(write.clone());
            } else {
                published_writes.push(write.clone());
            }
        }
        // One entry per table, with its staged commits in statement order: the
        // metadata commit folds them into one partition version each.
        //
        // The expectation is per touched partition, not a union of lists: each
        // statement validated the partitions *it* wrote against the versions it
        // saw (a partition it wrote but did not list did not exist yet, i.e.
        // version -1). Two statements that saw the same partition at different
        // versions cannot both be right - a peer committed in between - so the
        // block gives up with a serialization failure instead of publishing one
        // statement's rows over the peer's. A table with any append-only write
        // is never compared: its files are disjoint from every writer's.
        //
        // A rewrite (`CommitOp::UpdateCommit`) is published like any staged
        // commit: the metadata layer turns the partition's staged sequence into
        // its version, replacing the previous file set when the sequence
        // contains a rewrite. Nothing here filters the file operations - the
        // rewrite's `Del` operations and the replacement semantics travel to
        // the metadata commit as staged, so incrementals rebuild.
        struct TablePlan {
            table_info: lakesoul_metadata_proto::entity::TableInfo,
            data_commits: Vec<lakesoul_metadata_proto::entity::DataCommitInfo>,
            /// `partition_desc -> version every statement saw`, `None` when the
            /// table is append-only.
            expected: Option<std::collections::HashMap<String, i32>>,
            /// One descriptor per expected partition, for the commit's CAS.
            expected_info: std::collections::HashMap<
                String,
                lakesoul_metadata_proto::entity::PartitionInfo,
            >,
        }

        let mut plans: Vec<TablePlan> = Vec::new();
        for write in &published_writes {
            let key = crate::ddl_transaction::pending_key(
                lakesoul_metadata::pg_schema_of(&write.table_info),
                &write.table_info.table_name,
            );
            let effective = ddl
                .creates
                .get(&key)
                .filter(|create| create.table_info.table_id == write.table_info.table_id)
                .map(|create| create.table_info.clone())
                .or_else(|| {
                    ddl.alters
                        .get(&key)
                        .filter(|alter| {
                            alter.final_info.table_id == write.table_info.table_id
                        })
                        .map(|alter| alter.final_info.clone())
                })
                .unwrap_or_else(|| (*write.table_info).clone());
            let index = match plans
                .iter()
                .position(|plan| plan.table_info.table_id == write.table_info.table_id)
            {
                Some(index) => index,
                None => {
                    plans.push(TablePlan {
                        table_info: effective,
                        data_commits: Vec::new(),
                        expected: write.expected.as_ref().map(|_| Default::default()),
                        expected_info: Default::default(),
                    });
                    plans.len() - 1
                }
            };
            let plan = &mut plans[index];
            plan.data_commits.extend(write.data_commits.iter().cloned());
            let Some(expected) = plan.expected.as_mut() else {
                continue;
            };
            let Some(seen) = &write.expected else {
                // A table cannot be both append-only and compared.
                plan.expected = None;
                continue;
            };
            let captured = seen
                .iter()
                .map(|partition| (partition.partition_desc.as_str(), partition))
                .collect::<std::collections::HashMap<_, _>>();
            for commit in &write.data_commits {
                let version = captured
                    .get(commit.partition_desc.as_str())
                    .map_or(-1, |partition| partition.version);
                match expected.get(&commit.partition_desc) {
                    Some(known) if *known != version => {
                        return Err(LakeSoulMetaDataError::InsertConflict {
                            table_id: write.table_info.table_id.clone(),
                            partition_desc: commit.partition_desc.clone(),
                            expected_version: *known,
                            actual_version: version,
                        });
                    }
                    Some(_) => {}
                    None => {
                        expected.insert(commit.partition_desc.clone(), version);
                        let descriptor =
                            captured.get(commit.partition_desc.as_str()).map_or_else(
                                || lakesoul_metadata_proto::entity::PartitionInfo {
                                    table_id: write.table_info.table_id.clone(),
                                    partition_desc: commit.partition_desc.clone(),
                                    version: -1,
                                    ..Default::default()
                                },
                                |partition| (*partition).clone(),
                            );
                        plan.expected_info
                            .insert(commit.partition_desc.clone(), descriptor);
                    }
                }
            }
        }
        let tables = plans
            .into_iter()
            .map(|plan| TransactionTableCommit {
                table_info: plan.table_info,
                data_commits: plan.data_commits,
                expected: plan
                    .expected
                    .map(|_| plan.expected_info.into_values().collect()),
            })
            .collect();
        let changes = ddl.metadata_changeset(namespace, tables);
        let transaction = metadata.lock().await.take();
        match transaction {
            Some(transaction) => transaction.commit(changes).await?,
            None => client.commit_metadata_transaction(changes).await?,
        };
        Ok((published_writes, discarded_writes))
    }

    /// Publishes the block without letting the statement's cancellation decide
    /// the files' fate.
    ///
    /// The hook runs inside `with_cancellation`, which drops this future on a
    /// cancel request or a statement timeout. The publication is a metadata
    /// round trip that cannot be aborted half-way: if the future were dropped
    /// while it runs, the files' owner would delete files the metadata
    /// transaction may have just published. The task therefore runs to
    /// completion and is the single place that keeps the files (published) or
    /// deletes them (failed), returning the writes when it kept them.
    fn publish_detached(
        staged: StagedFiles,
        ddl: DdlChanges,
        client: MetaDataClientRef,
        session: Arc<PgSession>,
        metadata: Arc<tokio::sync::Mutex<Option<lakesoul_metadata::MetadataTransaction>>>,
    ) -> tokio::task::JoinHandle<Result<Vec<StagedWrite>, LakeSoulMetaDataError>> {
        let (context, writes) = staged.into_parts();
        let namespace = session.identity.database.clone();
        tokio::spawn(
            async move {
                match Self::publish(&namespace, &writes, &ddl, &client, &metadata).await {
                    Ok((published, discarded)) => {
                        if !discarded.is_empty() {
                            StagedFiles::delete(&context, &discarded).await;
                        }
                        if !ddl.is_empty() {
                            session.refresh_after_ddl(&ddl).await;
                        }
                        Ok(published)
                    }
                    Err(error) => {
                        // Only a definitive failure deletes the files: an unknown
                        // outcome may be visible, and an unwind out of the
                        // publication (a panic) keeps them for GC as well.
                        if !matches!(
                            error,
                            LakeSoulMetaDataError::InsertCommitOutcomeUnknown(_)
                        ) {
                            StagedFiles::delete(&context, &writes).await;
                        } else if !ddl.is_empty() {
                            Self::reload_after_unknown_ddl(session, ddl).await;
                        }
                        Err(error)
                    }
                }
            }
            .boxed(),
        )
    }

    /// Reloads the catalog for a block whose DDL may have been published.
    ///
    /// `40003` tells the client to check for the block's changes before it
    /// retries. Without a reload this coordinator keeps listing the catalog
    /// from before the `COMMIT` until its next background refresh, so a
    /// published `CREATE TABLE` would look aborted and invite a replay. The
    /// reload reads the metadata as it now is, so it is right whichever way
    /// the `COMMIT` went. A healthy metadata server answers in milliseconds,
    /// and the client's next statement sees the reloaded view; when it does
    /// not answer within [`UNKNOWN_DDL_RELOAD_WAIT`] (likely the reason the
    /// reply was lost), the reload carries on in the background rather than
    /// holding the answer for the pool timeout.
    async fn reload_after_unknown_ddl(session: Arc<PgSession>, ddl: DdlChanges) {
        let reload = tokio::spawn(async move { session.refresh_after_ddl(&ddl).await });
        match tokio::time::timeout(UNKNOWN_DDL_RELOAD_WAIT, reload).await {
            Ok(Ok(())) => {}
            Ok(Err(join)) => {
                warn!(%join, "the catalog reload after an unknown COMMIT failed");
            }
            Err(_) => warn!(
                "the catalog reload after an unknown COMMIT outlived its wait; \
                 it continues in the background"
            ),
        }
    }

    /// Builds the indexes of every table the block published.
    ///
    /// The block is committed at this point, and its writes never ran the
    /// inline maintenance of the write path, so it runs now on the published
    /// file set. A failure here is logged and never turns a successful
    /// `COMMIT` into an error: the data is published and readable, only the
    /// acceleration structures are missing (a later rebuild recreates them).
    async fn maintain_indexes(
        writes: &[StagedWrite],
        client: &MetaDataClientRef,
        context: &SessionContext,
    ) {
        /// Everything one table's maintenance needs, gathered over the
        /// block's statements.
        struct Target {
            table_info: lakesoul_metadata_proto::entity::TableInfo,
            primary_keys: Vec<String>,
            files: std::collections::HashMap<String, (Vec<String>, u64)>,
        }

        let mut targets: Vec<(String, Target)> = Vec::new();
        for write in writes {
            let index = match targets
                .iter()
                .position(|(table_id, _)| *table_id == write.table_info.table_id)
            {
                Some(index) => index,
                None => {
                    let (_, primary_keys) =
                        lakesoul_metadata::transfusion::parse_table_info_partitions(
                            &write.table_info.partitions,
                        );
                    targets.push((
                        write.table_info.table_id.clone(),
                        Target {
                            table_info: (*write.table_info).clone(),
                            primary_keys,
                            files: Default::default(),
                        },
                    ));
                    targets.len() - 1
                }
            };
            let target = &mut targets[index].1;
            // Index only newly written paths that survive the whole block.
            // A rewrite replaces the entire partition, including earlier
            // staged files and their row counts.
            for commit in &write.data_commits {
                let entry = target
                    .files
                    .entry(commit.partition_desc.clone())
                    .or_default();
                if commit.commit_op() == CommitOp::UpdateCommit {
                    entry.0.clear();
                    entry.1 = 0;
                }
                entry.0.extend(
                    commit
                        .file_ops
                        .iter()
                        .filter(|op| op.file_op() == FileOp::Add)
                        .map(|op| op.path.clone()),
                );
            }
            for (partition_desc, rows) in &write.rows {
                if let Some((_, staged_rows)) = target.files.get_mut(partition_desc) {
                    *staged_rows += *rows;
                }
            }
        }
        if targets.is_empty() {
            return;
        }
        let object_store_options =
            LakeSoulProviderOptions::from_session(&context.state()).object_store_options;
        for (_, target) in targets {
            let table = format!(
                "{}.{}",
                target.table_info.table_namespace, target.table_info.table_name
            );
            if let Err(error) =
                lakesoul_datafusion::datasource::file_format::maintain_indexes(
                    client,
                    &target.table_info,
                    &target.primary_keys,
                    &object_store_options,
                    &target.files,
                )
                .await
            {
                warn!(
                    table = %table,
                    %error,
                    "index maintenance after COMMIT failed; the block is still committed"
                );
            }
        }
    }

    fn log_end(state: &TransactionState, outcome: &str) {
        debug!(
            isolation = ?state.isolation,
            elapsed_ms = state.started.elapsed().as_millis() as u64,
            staged_files = state.gauges.staged_files(),
            staged_bytes = state.staged_bytes,
            outcome,
            "transaction block ended"
        );
    }

    /// Counts a block that ended, by how it ended.
    fn count_end(outcome: &'static str) {
        metrics::counter!(COMMITS_TOTAL, "outcome" => outcome).increment(1);
    }

    /// The response for a transaction-family statement, `None` for anything
    /// this hook does not answer.
    pub(crate) async fn respond(
        statement: &Statement,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Option<Response>> {
        let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
            // Startup failed or a test drives the hooks without a session:
            // leaving the statement to the other hooks would turn a
            // transaction command into a planner error, so say so.
            warn!(
                statement = %statement,
                "transaction statement without a connection session"
            );
            return Ok(None);
        };
        if let Some(error) =
            read_only_rejection(&session, statement, client.transaction_status())
        {
            return Err(error);
        }
        match statement {
            Statement::StartTransaction { modes, .. } => {
                let status = client.transaction_status();
                let stale = {
                    let mut block = session.transaction.lock();
                    if status != TransactionStatus::Idle
                        && let Some(state) = block.as_mut()
                    {
                        if std::mem::take(&mut state.implicit) {
                            // As in PostgreSQL, the statements that ran before
                            // this BEGIN are part of the block it opens.
                            state.read_only =
                                access_mode(modes).unwrap_or(state.read_only);
                            let begun = Response::TransactionStart(Tag::new("BEGIN"));
                            return Ok(Some(begun));
                        }
                        // PostgreSQL ignores a nested BEGIN with a warning.
                        warn!("BEGIN command ignored: already in transaction block");
                        return Ok(Some(Response::Execution(Tag::new("BEGIN"))));
                    }
                    // A block the client never saw - its `BEGIN` response was
                    // interrupted before pgwire reported the transaction - is
                    // replaced, not reported as nested: this BEGIN opens the
                    // transaction the client is asking for. Whatever it staged
                    // was never acknowledged, so it is deleted.
                    block.take()
                };
                if let Some(stale) = stale {
                    warn!("replacing a transaction block the client never learned about");
                    clear_sink(&session);
                    if !stale.ddl.is_empty() {
                        session.settings.bump();
                    }
                    rollback_metadata(&stale.metadata).await;
                    StagedFiles::new(&session.session.context, stale.pending)
                        .discard()
                        .await;
                }
                let settings = BlockSettings::begin(ConnectionSettingsState::capture(
                    &session.session,
                    client.metadata(),
                ));
                let mut state = TransactionState::new(Self::ISOLATION, settings);
                state.read_only = access_mode(modes)
                    .unwrap_or_else(|| default_transaction_read_only(&session, &*client));
                *session.transaction.lock() = Some(state);
                install_sink(&session);
                Ok(Some(Response::TransactionStart(Tag::new("BEGIN"))))
            }
            Statement::Commit { chain: true, .. } => Err(unsupported("COMMIT AND CHAIN")),
            Statement::Rollback { chain: true, .. } => {
                Err(unsupported("ROLLBACK AND CHAIN"))
            }
            Statement::Savepoint { name } => {
                let (metadata, index) = {
                    let block = session.transaction.lock();
                    let Some(state) = block.as_ref().filter(|state| !state.implicit)
                    else {
                        return Err(no_active_transaction("SAVEPOINT"));
                    };
                    (Arc::clone(&state.metadata), state.savepoints.len())
                };
                if let Some(transaction) = metadata.lock().await.as_mut() {
                    transaction.savepoint(index).await.map_err(commit_error)?;
                }
                let settings =
                    ConnectionSettingsState::capture(&session.session, client.metadata());
                let mut block = session.transaction.lock();
                if let Some(state) = block.as_mut() {
                    let savepoint = state.savepoint(savepoint_name(name), settings);
                    state.savepoints.push(savepoint);
                }
                Ok(Some(Response::Execution(Tag::new("SAVEPOINT"))))
            }
            Statement::ReleaseSavepoint { name } => {
                let name = savepoint_name(name);
                let (metadata, index) = {
                    let mut block = session.transaction.lock();
                    let Some(state) = block.as_mut().filter(|state| !state.implicit)
                    else {
                        return Err(no_active_transaction("RELEASE SAVEPOINT"));
                    };
                    let Some(index) = state
                        .savepoints
                        .iter()
                        .rposition(|savepoint| savepoint.name == name)
                    else {
                        return Err(savepoint_not_found(&name));
                    };
                    state.savepoints.truncate(index);
                    (Arc::clone(&state.metadata), index)
                };
                if let Some(transaction) = metadata.lock().await.as_mut() {
                    transaction
                        .release_savepoint(index)
                        .await
                        .map_err(commit_error)?;
                }
                Ok(Some(Response::Execution(Tag::new("RELEASE"))))
            }
            Statement::Rollback {
                savepoint: Some(name),
                ..
            } => {
                let name = savepoint_name(name);
                let (metadata, index) = {
                    let block = session.transaction.lock();
                    let Some(state) = block.as_ref().filter(|state| !state.implicit)
                    else {
                        return Err(no_active_transaction("ROLLBACK TO SAVEPOINT"));
                    };
                    let Some(index) = state
                        .savepoints
                        .iter()
                        .rposition(|savepoint| savepoint.name == name)
                    else {
                        return Err(savepoint_not_found(&name));
                    };
                    (Arc::clone(&state.metadata), index)
                };
                if let Some(transaction) = metadata.lock().await.as_mut() {
                    transaction
                        .rollback_to_savepoint(index)
                        .await
                        .map_err(commit_error)?;
                }
                let rolled_back = session
                    .transaction
                    .lock()
                    .as_mut()
                    .map(|state| state.rollback_to(index));
                let discarded = match rolled_back {
                    // The later portals, also if they never ran, and the
                    // settings go back with the rest of the savepoint's
                    // state, before the cancellable file cleanup below.
                    Some(RolledBack {
                        discarded,
                        settings,
                        portals,
                    }) => {
                        for portal in &portals {
                            client.portal_store().rm_portal(portal);
                            session.forget_portal(client, portal);
                        }
                        crate::transaction_settings::restore(
                            &session,
                            client.metadata_mut(),
                            &settings,
                        )?;
                        discarded
                    }
                    None => Vec::new(),
                };
                if !discarded.is_empty() {
                    StagedFiles::delete(&session.session.context, &discarded).await;
                }
                // `ROLLBACK TO` recovers a failed block: PostgreSQL leaves the
                // transaction usable and reports no error state.
                session.settings.bump();
                client.set_transaction_status(TransactionStatus::Transaction);
                Ok(Some(Response::Execution(Tag::new("ROLLBACK"))))
            }
            Statement::Commit { .. } => {
                // `END` parses as a `Commit` too. A failed block never
                // publishes: PostgreSQL answers its `COMMIT` with the ROLLBACK
                // tag and ends the transaction.
                let failed = client.transaction_status() == TransactionStatus::Error;
                let state = session.transaction.lock().take();
                clear_sink(&session);
                Self::close_portals(&session, client);
                let Some(state) = state else {
                    return Ok(Some(Response::TransactionEnd(Tag::new("COMMIT"))));
                };
                Self::log_end(&state, if failed { "rollback" } else { "commit" });
                // The fields are moved out one by one: the gauge owner stays
                // alive until the block's work (publication or cleanup) ends.
                let mut state = state;
                let pending = std::mem::take(&mut state.pending);
                let ddl = std::mem::take(&mut state.ddl);
                let metadata = Arc::clone(&state.metadata);
                let settings = state.settings;
                let temp_created = std::mem::take(&mut state.temp_created);
                let temp_dropped = std::mem::take(&mut state.temp_dropped);
                let has_ddl = !ddl.is_empty();
                let has_views = !ddl.views.is_empty();
                let comments_changed = ddl.comments_changed;
                // The files stay owned until the publication's outcome is
                // known. The publication itself runs detached: a cancelled
                // `COMMIT` must not delete files it may have published.
                let staged = StagedFiles::new(&session.session.context, pending);
                if failed {
                    // The block is gone before either cleanup await. A cancel
                    // must not leave the wire connection in a nonexistent block.
                    client.set_transaction_status(TransactionStatus::Idle);
                    if has_ddl {
                        session.settings.bump();
                    }
                    // A failed block is rolled back, settings included.
                    let restored = crate::transaction_settings::restore(
                        &session,
                        client.metadata_mut(),
                        settings.at_begin(),
                    );
                    rollback_metadata(&metadata).await;
                    staged.discard().await;
                    rollback_temp_tables(&session.session, &temp_created, &temp_dropped);
                    restored?;
                    Self::count_end("rollback");
                    return Ok(Some(Response::TransactionEnd(Tag::new("ROLLBACK"))));
                }
                let publication = Self::publish_detached(
                    staged,
                    ddl,
                    Arc::clone(&session.meta_client),
                    Arc::clone(&session.session),
                    metadata,
                );
                // The block is over the moment its publication starts, and the
                // task decides the files' fate on its own. Report the
                // connection idle before waiting for it (and before the index
                // build): a cancel while either runs must not leave the client
                // in a failed transaction it never entered, and a failure
                // reports idle just as PostgreSQL does for a failed COMMIT.
                client.set_transaction_status(TransactionStatus::Idle);
                // `SET LOCAL` overrides end with the block. They are dropped
                // before the publication is awaited: a cancel while it runs
                // must not leave a block-scoped value in the session.
                crate::transaction_settings::restore_local(
                    &session,
                    client.metadata_mut(),
                    &settings,
                )?;
                // A failed publication aborts the transaction, so its
                // settings go back to their values at `BEGIN`.
                let abort_settings = |client: &mut dyn HookClient| {
                    crate::transaction_settings::restore(
                        &session,
                        client.metadata_mut(),
                        settings.at_begin(),
                    )
                };
                match publication.await {
                    Ok(Ok(writes)) => {
                        // Published, and the files are no longer ours to
                        // delete. Index maintenance is cancellable: a cancel
                        // here costs shards, never data.
                        Self::maintain_indexes(
                            &writes,
                            &session.meta_client,
                            &session.session.context,
                        )
                        .await;
                        if has_views
                            && let Some(catalog) = crate::view_catalog::view_catalog(
                                &session.session.context,
                            )
                            && let Err(error) = catalog.load_all().await
                        {
                            warn!(%error, "reloading views after COMMIT failed");
                        }
                        if comments_changed
                            && let Some(catalog) =
                                crate::comment::comment_catalog(&session.session.context)
                            && let Err(error) = catalog.refresh().await
                        {
                            warn!(%error, "reloading comments after COMMIT failed");
                        }
                        if has_ddl
                            && let Some(catalog) =
                                crate::pg_index::index_catalog(&session.session.context)
                            && let Err(error) = catalog.refresh().await
                        {
                            warn!(%error, "reloading the index catalog after COMMIT failed");
                        }
                        if has_ddl {
                            session.settings.bump();
                        }
                        Self::count_end("commit");
                        Ok(Some(Response::TransactionEnd(Tag::new("COMMIT"))))
                    }
                    Ok(Err(error)) => {
                        // A lost metadata COMMIT reply is the unknown outcome
                        // (`40003`), not a failure: the block may be published.
                        // Counted before anything below can return early.
                        Self::count_end(
                            if matches!(
                                error,
                                LakeSoulMetaDataError::InsertCommitOutcomeUnknown(_)
                            ) {
                                "unknown"
                            } else {
                                "failure"
                            },
                        );
                        if has_ddl {
                            session.settings.bump();
                        }
                        abort_settings(client)?;
                        Err(commit_error(error))
                    }
                    Err(join) => {
                        // The publication task panicked: the block's outcome is
                        // unknown, so its files are not deleted here either.
                        warn!(%join, "the COMMIT publication task failed");
                        Self::count_end("unknown");
                        if has_ddl {
                            session.settings.bump();
                        }
                        abort_settings(client)?;
                        Err(unknown_outcome(format!(
                            "the publication task failed: {join}"
                        )))
                    }
                }
            }
            Statement::Rollback { .. } => {
                let state = session.transaction.lock().take();
                clear_sink(&session);
                Self::close_portals(&session, client);
                if let Some(state) = state {
                    Self::log_end(&state, "rollback");
                    let staged =
                        StagedFiles::new(&session.session.context, state.pending);
                    // As for failed COMMIT, mark the block ended before any
                    // cancellable cleanup, including the metadata rollback.
                    client.set_transaction_status(TransactionStatus::Idle);
                    if !state.ddl.is_empty() {
                        session.settings.bump();
                    }
                    let restored = crate::transaction_settings::restore(
                        &session,
                        client.metadata_mut(),
                        state.settings.at_begin(),
                    );
                    rollback_metadata(&state.metadata).await;
                    staged.discard().await;
                    rollback_temp_tables(
                        &session.session,
                        &state.temp_created,
                        &state.temp_dropped,
                    );
                    restored?;
                    Self::count_end("rollback");
                }
                Ok(Some(Response::TransactionEnd(Tag::new("ROLLBACK"))))
            }
            Statement::Discard {
                object_type: DiscardObject::ALL,
            } if is_open(&session, client.transaction_status()) => Err(sqlstate_error(
                &SqlState::ACTIVE_SQL_TRANSACTION,
                "DISCARD ALL cannot run inside a transaction block",
            )),
            Statement::Set(Set::SetTransaction {
                modes,
                session: false,
                ..
            }) if access_mode(modes).is_some() => {
                // `SET TRANSACTION READ ONLY` / `READ WRITE`. Outside a block
                // PostgreSQL only warns and changes nothing; inside it sets
                // the block's access mode. LakeSoul has no statement-level
                // snapshot counter, so switching back to read-write after a
                // query is accepted here instead of PostgreSQL's `25001`.
                let read_only = access_mode(modes) == Some(true);
                if !is_open(&session, client.transaction_status()) {
                    return Ok(None);
                }
                let mut block = session.transaction.lock();
                if let Some(state) = block.as_mut() {
                    // PostgreSQL's `check_transaction_read_only`: a
                    // subtransaction cannot make a read-only block writable.
                    if !read_only && state.read_only && !state.savepoints.is_empty() {
                        return Err(sqlstate_error(
                            &SqlState::ACTIVE_SQL_TRANSACTION,
                            "cannot set transaction read-write mode inside a read-only transaction",
                        ));
                    }
                    state.read_only = read_only;
                    return Ok(Some(Response::Execution(Tag::new("SET"))));
                }
                Ok(None)
            }
            Statement::Set(Set::SetTransaction {
                modes,
                session: true,
                ..
            }) if access_mode(modes).is_some() => {
                // `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` sets
                // `default_transaction_read_only` for the transactions that
                // follow and leaves an open block's mode alone, as in
                // PostgreSQL. It is stored where `SET
                // default_transaction_read_only` stores it, so either spelling
                // (and `RESET`) is what the next `BEGIN` reads.
                let value = if access_mode(modes) == Some(true) {
                    "on"
                } else {
                    "off"
                };
                // An ordinary session assignment: `ROLLBACK` undoes it.
                crate::transaction_settings::note_session_assignment(
                    &*client,
                    crate::transaction_settings::SettingKey::Metadata(
                        DEFAULT_READ_ONLY_PARAMETER.to_string(),
                    ),
                );
                // An earlier `set_config` override would hide the new value.
                crate::session_settings::reset_session_parameter(
                    &*client,
                    DEFAULT_READ_ONLY_PARAMETER,
                );
                client
                    .metadata_mut()
                    .insert(DEFAULT_READ_ONLY_PARAMETER.to_string(), value.to_string());
                Ok(Some(Response::Execution(Tag::new("SET"))))
            }
            _ => Ok(None),
        }
    }

    /// Whether `handle` answers this statement, so the extended protocol gives
    /// it a plan instead of handing it to DataFusion.
    fn claims(statement: &Statement) -> bool {
        matches!(
            statement,
            Statement::StartTransaction { .. }
                | Statement::Commit { .. }
                | Statement::Rollback { .. }
                | Statement::Savepoint { .. }
                | Statement::ReleaseSavepoint { .. }
        )
    }
}

/// The placeholder plan a transaction statement is parsed into: it is never
/// executed, the response comes from [`LakeSoulTransactionHook::respond`].
fn transaction_plan() -> LogicalPlan {
    LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(DFSchema::empty()),
    })
}

impl QueryHook for LakeSoulTransactionHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move { Self::respond(statement, client).await.transpose() })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move { Self::claims(statement).then(|| Ok(transaction_plan())) })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            if !Self::claims(statement) {
                let session = match crate::server::connection_session(client) {
                    Ok(session) => session,
                    Err(error) => return Some(Err(error)),
                };
                if is_open(&session, client.transaction_status())
                    && let Err(error) = lock_plan_tables(&session, logical_plan).await
                {
                    return Some(Err(error));
                }
            }
            Self::respond(statement, client).await.transpose()
        })
    }
}

/// Fold an unquoted savepoint name the way PostgreSQL folds identifiers.
fn savepoint_name(name: &datafusion::sql::sqlparser::ast::Ident) -> String {
    if name.quote_style.is_some() {
        name.value.clone()
    } else {
        name.value.to_ascii_lowercase()
    }
}

/// The GUC a `BEGIN` without an access mode reads.
const DEFAULT_READ_ONLY_PARAMETER: &str = "default_transaction_read_only";

/// Whether a block opened without `READ ONLY`/`READ WRITE` starts read-only:
/// the connection's `default_transaction_read_only`, whichever way it was set
/// (`SET`, `SET SESSION CHARACTERISTICS`, `set_config`, startup).
fn default_transaction_read_only(
    session: &ConnectionSession,
    client: &(impl ClientInfo + ?Sized),
) -> bool {
    let value = session
        .session
        .parameters
        .display_value(client, DEFAULT_READ_ONLY_PARAMETER);
    parse_bool_setting(&value).unwrap_or(false)
}

/// A PostgreSQL boolean setting: `on`/`off`, `true`/`false`, `yes`/`no`,
/// `1`/`0`, case-insensitive, with PostgreSQL's unique-prefix spellings.
pub(crate) fn parse_bool_setting(raw: &str) -> Option<bool> {
    let value = raw.trim().to_ascii_lowercase();
    match value.as_str() {
        "on" | "1" => return Some(true),
        "off" | "of" | "0" => return Some(false),
        "" | "o" => return None,
        _ => {}
    }
    if "true".starts_with(&value) || "yes".starts_with(&value) {
        Some(true)
    } else if "false".starts_with(&value) || "no".starts_with(&value) {
        Some(false)
    } else {
        None
    }
}

/// The access mode a transaction statement asks for: `Some(true)` for
/// `READ ONLY`, `Some(false)` for `READ WRITE`, `None` when it sets neither.
fn access_mode(modes: &[TransactionMode]) -> Option<bool> {
    modes.iter().find_map(|mode| match mode {
        TransactionMode::AccessMode(TransactionAccessMode::ReadOnly) => Some(true),
        TransactionMode::AccessMode(TransactionAccessMode::ReadWrite) => Some(false),
        TransactionMode::IsolationLevel(_) => None,
    })
}

/// PostgreSQL's `25006` for a write inside a read-only block.
pub(crate) fn read_only_rejection(
    session: &ConnectionSession,
    statement: &Statement,
    status: TransactionStatus,
) -> Option<PgWireError> {
    if !is_open(session, status) {
        return None;
    }
    let read_only = session
        .transaction
        .lock()
        .as_ref()
        .is_some_and(|state| state.read_only);
    if !read_only {
        return None;
    }
    let command = write_command(statement)?;
    Some(user_error(
        "25006",
        format!("cannot execute {command} in a read-only transaction"),
    ))
}

/// The PostgreSQL command tag of a statement that changes data or schema.
/// Matching this tag is how PostgreSQL words `PreventCommandIfReadOnly`.
fn write_command(statement: &Statement) -> Option<String> {
    Some(match statement {
        Statement::Insert(_) => "INSERT".to_string(),
        Statement::Update(_) => "UPDATE".to_string(),
        Statement::Delete(_) => "DELETE".to_string(),
        Statement::Truncate(_) => "TRUNCATE TABLE".to_string(),
        Statement::CreateTable(_) => "CREATE TABLE".to_string(),
        Statement::CreateView(_) => "CREATE VIEW".to_string(),
        Statement::CreateIndex(_) => "CREATE INDEX".to_string(),
        Statement::CreateSchema { .. } => "CREATE SCHEMA".to_string(),
        Statement::AlterTable(_) => "ALTER TABLE".to_string(),
        Statement::Drop { object_type, .. } => format!("DROP {object_type}"),
        Statement::Copy { to: false, .. } => "COPY FROM".to_string(),
        Statement::Merge { .. } => "MERGE".to_string(),
        // Catalog changes the DDL hooks stage with the block.
        Statement::Comment { .. } => "COMMENT".to_string(),
        Statement::AlterView { .. } => "ALTER VIEW".to_string(),
        Statement::AlterSchema(_) => "ALTER SCHEMA".to_string(),
        Statement::CreateDatabase { .. } => "CREATE DATABASE".to_string(),
        Statement::Grant(_) => "GRANT".to_string(),
        Statement::Revoke(_) => "REVOKE".to_string(),
        // `EXPLAIN ANALYZE` runs its statement; PostgreSQL names the inner
        // command in the error.
        Statement::Explain {
            analyze,
            options,
            statement,
            ..
        } if *analyze || explain_option_analyze(options.as_deref()) => {
            return write_command(statement);
        }
        _ => return None,
    })
}

/// Whether PostgreSQL-style `EXPLAIN (ANALYZE [true|on|1])` options ask to
/// run the statement.
fn explain_option_analyze(options: Option<&[UtilityOption]>) -> bool {
    options.unwrap_or_default().iter().any(|option| {
        option.name.value.eq_ignore_ascii_case("analyze")
            && option.arg.as_ref().is_none_or(|arg| {
                parse_bool_setting(arg.to_string().trim_matches('\'')).unwrap_or(false)
            })
    })
}

/// PostgreSQL's error for a savepoint command outside a transaction block.
fn no_active_transaction(statement: &str) -> PgWireError {
    sqlstate_error(
        &SqlState::NO_ACTIVE_SQL_TRANSACTION,
        format!("{statement} can only be used in transaction blocks"),
    )
}

/// PostgreSQL's error for `RELEASE`/`ROLLBACK TO` naming an unknown savepoint.
fn savepoint_not_found(name: &str) -> PgWireError {
    sqlstate_error(
        &SqlState::S_E_INVALID_SPECIFICATION,
        format!("savepoint \"{name}\" does not exist"),
    )
}

/// Prepared plans can lose their scans during optimization (WHERE FALSE,
/// LIMIT 0, eliminated subqueries). Lock their dependencies before that step.
async fn lock_plan_tables(
    session: &ConnectionSession,
    plan: &LogicalPlan,
) -> PgWireResult<()> {
    let Some(sink) = deferred_commit(session).and_then(|handle| handle.get()) else {
        return Ok(());
    };
    let mut tables = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source)
            && let Some(table) = provider.downcast_ref::<lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider>()
        {
            tables.push(table.table_info());
        }
        Ok(TreeNodeRecursion::Continue)
    }).map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    tables.sort_unstable_by(|left, right| left.table_id.cmp(&right.table_id));
    // Validate each reference, including repeated IDs: a plan assembled while
    // a definition changed must not silently keep one stale reference.
    for table in tables {
        sink.lock_table(&session.meta_client, &table)
            .await
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    }
    Ok(())
}

/// A statement this front end refuses inside a block.
fn unsupported(statement: &str) -> PgWireError {
    sqlstate_error(
        &SqlState::FEATURE_NOT_SUPPORTED,
        format!("{statement} is not supported in a LakeSoul transaction block"),
    )
}

/// The SQLSTATE a failed publication reports.
pub(crate) fn commit_error(error: LakeSoulMetaDataError) -> PgWireError {
    let sqlstate = match &error {
        // The block lost a race with a concurrent writer, or the table it was
        // written against was redefined underneath it: either way the client
        // retries the transaction.
        LakeSoulMetaDataError::CommitConflict(_)
        | LakeSoulMetaDataError::InsertConflict { .. }
        | LakeSoulMetaDataError::NotFound(_) => SqlState::T_R_SERIALIZATION_FAILURE,
        LakeSoulMetaDataError::AlreadyExists(_) => SqlState::DUPLICATE_SCHEMA,
        LakeSoulMetaDataError::DependentObjects(_) => {
            SqlState::DEPENDENT_OBJECTS_STILL_EXIST
        }
        LakeSoulMetaDataError::PostgresError(error) => metadata_sqlstate(error)
            .cloned()
            .unwrap_or(SqlState::INTERNAL_ERROR),
        // The metadata `COMMIT` was sent but its answer never arrived, so the
        // block may already be visible. A client that read this as a rollback
        // and replayed the block would publish it twice.
        LakeSoulMetaDataError::InsertCommitOutcomeUnknown(cause) => {
            return unknown_outcome(cause.to_string());
        }
        _ => SqlState::INTERNAL_ERROR,
    };
    sqlstate_error(&sqlstate, error.to_string())
}

/// `40003` for a `COMMIT` that may have published the block; its files are
/// kept, and the client has to look before it retries.
fn unknown_outcome(cause: String) -> PgWireError {
    sqlstate_error(
        &SqlState::T_R_STATEMENT_COMPLETION_UNKNOWN,
        format!(
            "COMMIT outcome is unknown: the transaction may have been published \
             and its files are kept; check for its changes before retrying: {cause}"
        ),
    )
}

#[cfg(test)]
mod staged_limit_tests {
    use super::*;
    use lakesoul_datafusion::write_mode::{StagedWrite, WriteViolation};

    /// One staged write holding a single added file of `size` bytes.
    fn staged_write(size: i64) -> StagedWrite {
        use lakesoul_metadata_proto::entity::{
            CommitOp, DataCommitInfo, DataFileOp, FileOp, TableInfo,
        };
        StagedWrite {
            table_info: Arc::new(TableInfo {
                table_id: "staged-limit".to_string(),
                ..Default::default()
            }),
            data_commits: vec![DataCommitInfo {
                table_id: "staged-limit".to_string(),
                partition_desc: "p".to_string(),
                file_ops: vec![DataFileOp {
                    path: "file:///tmp/staged-limit.parquet".to_string(),
                    file_op: FileOp::Add as i32,
                    size,
                    ..Default::default()
                }],
                commit_op: CommitOp::AppendCommit as i32,
                ..Default::default()
            }],
            expected: None,
            rows: vec![("p".to_string(), 1)],
        }
    }

    fn violation(error: DataFusionError) -> WriteViolation {
        match error {
            DataFusionError::External(error) => *error
                .downcast::<WriteViolation>()
                .expect("a write violation"),
            other => panic!("expected a write violation, got {other:?}"),
        }
    }

    /// The block refuses a write that would exceed either bound, and keeps the
    /// writes it already accepted.
    #[test]
    fn a_staged_write_over_the_limit_is_refused() {
        for (limits, expected) in [
            (
                crate::limits::Limits {
                    max_staged_files_per_transaction: 1,
                    ..Default::default()
                },
                "files",
            ),
            (
                crate::limits::Limits {
                    max_staged_bytes_per_transaction: 150,
                    ..Default::default()
                },
                "bytes",
            ),
        ] {
            let transaction = shared();
            *transaction.lock() = Some(TransactionState::new(
                Isolation::ReadCommitted,
                BlockSettings::default(),
            ));
            let sink = BlockSink {
                transaction: Arc::clone(&transaction),
                limits,
            };
            let size = if expected == "bytes" { 100 } else { 1 };
            sink.stage(staged_write(size))
                .expect("the first write fits");
            let error = sink
                .stage(staged_write(size))
                .expect_err("the second write exceeds the bound");
            assert_eq!(violation(error).sqlstate(), "54000");
            assert_eq!(
                transaction.lock().as_ref().expect("open").pending.len(),
                1,
                "the accepted write stays staged"
            );
        }
    }

    /// Open blocks, their staged files and the end outcomes are exported, and
    /// the gauges return to zero when the block state drops.
    #[test]
    fn block_metrics_track_blocks_staged_files_and_outcomes() {
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let (open, closed) = metrics::with_local_recorder(&recorder, || {
            register_metrics();
            let transaction = shared();
            *transaction.lock() = Some(TransactionState::new(
                Isolation::ReadCommitted,
                BlockSettings::default(),
            ));
            let sink = BlockSink {
                transaction: Arc::clone(&transaction),
                limits: crate::limits::Limits::default(),
            };
            sink.stage(staged_write(1)).expect("first write");
            sink.stage(staged_write(1)).expect("second write");
            // `ROLLBACK TO SAVEPOINT` releases the files staged after it.
            transaction
                .lock()
                .as_mut()
                .expect("open")
                .gauges
                .restore_staged(1);
            let open = handle.render();
            drop(sink);
            drop(transaction);
            for outcome in COMMIT_OUTCOMES {
                LakeSoulTransactionHook::count_end(outcome);
            }
            (open, handle.render())
        });
        for series in ["lakesoul_open_transactions 1", "lakesoul_staged_files 1"] {
            assert!(
                open.lines().any(|line| line == series),
                "{series} missing in:\n{open}"
            );
        }
        for series in [
            "lakesoul_open_transactions 0",
            "lakesoul_staged_files 0",
            "lakesoul_transaction_commits_total{outcome=\"commit\"} 1",
            "lakesoul_transaction_commits_total{outcome=\"rollback\"} 1",
            "lakesoul_transaction_commits_total{outcome=\"failure\"} 1",
            "lakesoul_transaction_commits_total{outcome=\"unknown\"} 1",
        ] {
            assert!(
                closed.lines().any(|line| line == series),
                "{series} missing in:\n{closed}"
            );
        }
    }

    /// Creation numbers are never reused, a completed portal keeps its own, and
    /// closed portals leave nothing behind.
    #[test]
    fn portal_lifetimes_follow_creation_and_stay_bounded() {
        let mut portals = PortalLifetimes::default();
        portals.create("old");
        portals.complete("before the block");
        let mark = portals.latest;
        for _ in 0..3 {
            portals.create("new");
            portals.complete("new");
            portals.complete("old");
            assert_eq!(portals.close_after(mark), ["new"]);
            assert!(!portals.is_completed("new"));
        }
        assert!(portals.is_completed("old"));
        assert!(portals.is_completed("before the block"));
        assert_eq!(portals.latest, mark + 3);

        for _ in 0..100 {
            portals.create("");
        }
        assert_eq!(portals.open.len(), 3);
        portals.close_all(Some("old"));
        assert!(portals.is_completed("old"));
        portals.close("old");
        assert!(portals.open.is_empty());
    }

    /// The idle timeout accepts PostgreSQL's time units and bare milliseconds.
    #[test]
    fn timeout_values_parse_as_in_postgresql() {
        for (raw, expected) in [
            ("0", Some(0)),
            ("150", Some(150)),
            ("150ms", Some(150)),
            ("2s", Some(2000)),
            ("1.5s", Some(1500)),
            ("2min", Some(120_000)),
            ("1h", Some(3_600_000)),
            ("1000us", Some(1)),
            ("-1", None),
            ("soon", None),
            ("", None),
            // Units are case-sensitive, as in PostgreSQL.
            ("5S", None),
            ("1MIN", None),
            // The value must fit an `int` of milliseconds.
            ("2147483647", Some(2_147_483_647)),
            ("2147483648", None),
            ("100d", None),
            ("24d", Some(2_073_600_000)),
        ] {
            assert_eq!(parse_timeout_millis(raw), expected, "{raw}");
        }
    }

    /// `SHOW` uses PostgreSQL's display form: the largest exact unit.
    #[test]
    fn timeout_values_display_as_in_postgresql() {
        for (millis, expected) in [
            (0, "0"),
            (100, "100ms"),
            (1_500, "1500ms"),
            (5_000, "5s"),
            (90_000, "90s"),
            (120_000, "2min"),
            (3_600_000, "1h"),
            (86_400_000, "1d"),
        ] {
            assert_eq!(format_timeout_millis(millis), expected, "{millis}");
        }
    }
}
