// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Read-only statement policy for the PostgreSQL wire server.
//!
//! The server exposes LakeSoul tables for analytical queries only. Anything
//! that is not a query, an `EXPLAIN` of a query, or a session/transaction
//! control statement is rejected with SQLSTATE `0A000`
//! (feature_not_supported) before it reaches DataFusion execution, so a
//! write or DDL can never run against LakeSoul metadata or data files.
//!
//! [`ReadOnlyStatementGuard`] is installed as the *last* statement hook of
//! the connection-local `DfSessionService`, after the upstream
//! cursor/set-show/transaction hooks: those keep handling their statements
//! and can still short-circuit (e.g. with [`FailedTransactionGuard`]'s
//! PostgreSQL "current transaction is aborted" error) before the guard sees
//! anything else. Rejections happen
//!
//! - in the simple protocol: per statement, before `SessionContext::sql`
//!   executes it;
//! - in the extended protocol: at `Parse` time, so clients get one
//!   consistent read-only error instead of DataFusion's "unsupported
//!   statement" planning error.
//!
//! A simple-protocol batch runs its statements before the first rejected
//! one; those can only be reads or session-local control statements, so no
//! persistent state changes before the error.
//!
//! One hook runs between the transaction hook and the upstream `SET` hook:
//! `SessionSettingsHook` claims `SET TIME ZONE` (whose upstream branch writes
//! through a discarded `SessionContext::state()` clone), `RESET` and `DISCARD
//! ALL`, i.e. the connection-local settings and their restoration. It is
//! installed after the transaction hook, so a failed transaction
//! rejects these statements with `25P02` before any setting is changed, and
//! after [`ReadCommittedOnlyGuard`], so isolation assignments keep their own
//! validation. It still precedes `SetShowHook` so the broken upstream branch
//! never sees a time-zone assignment.
//!
//! Transaction *isolation* is checked by [`ReadCommittedOnlyGuard`], which
//! runs before the upstream transaction hook: the session has no
//! multi-statement snapshot, so only `READ COMMITTED` (or no explicit level)
//! is accepted — in transaction syntax (`BEGIN ISOLATION LEVEL ...`,
//! `SET TRANSACTION ...`) and via the `default_transaction_isolation` GUC,
//! which the upstream `SET` hook would otherwise acknowledge without
//! applying. The same check runs at connection startup
//! ([`rejected_startup_isolation`]), where a conflicting request is a
//! `FATAL` error.
//!
//! `SET TRANSACTION ISOLATION LEVEL` inside a block that has already staged a
//! write reports PostgreSQL's `25001` instead: PostgreSQL validates the level
//! in the GUC's assign hook, which refuses a *changing* level once a snapshot
//! exists ("must be called before any query") while assigning the current
//! level again stays legal. LakeSoul fixes the level at `READ COMMITTED`, so a
//! staged write — the statement that has taken a metadata snapshot — is the
//! state in which the requested change is a `25001` rather than the `0A000`
//! support boundary.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::ParamValues;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    CloseCursor, DiscardObject, Expr, ObjectName, ObjectType, Query, Set, SetExpr,
    Statement, TransactionIsolationLevel, TransactionMode,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::hooks::cursor::CursorStatementHook;
use datafusion_postgres::hooks::set_show::SetShowHook;
use datafusion_postgres::pgwire;
use pgwire::api::ClientInfo;
use pgwire::api::results::Response;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::failed_transaction::FailedTransactionGuard;
use crate::server::ConnectionSession;
use crate::session_settings::SessionSettingsHook;

/// SQLSTATE for rejected statements (read-only error mapping).
const FEATURE_NOT_SUPPORTED: &str = "0A000";

/// Statement hooks executed by every connection-local service.
///
/// The hooks of one connection, with `connection_hooks` spliced in after the
/// transaction hook.
///
/// The read-only guard runs last so the upstream hooks keep first claim on
/// cursor, `SET`/`SHOW` and transaction statements; the isolation guard runs
/// first because it must see `BEGIN`/`SET TRANSACTION` before the transaction
/// hook answers them. [`FailedTransactionGuard`] sits immediately in front of
/// [`crate::transaction::LakeSoulTransactionHook`], so a failed transaction
/// block is rejected with PostgreSQL's `25P02` before the transaction hook can
/// answer it; only `COMMIT`/`ROLLBACK` still reach the transaction hook.
/// [`SessionSettingsHook`] runs after the transaction hook so a failed
/// transaction (`25P02`) is reported before any `SET TIME ZONE`/`RESET`/
/// `DISCARD ALL` could mutate session state, and before `SetShowHook` so the
/// broken upstream `SET TIME ZONE` branch never runs.
///
/// A hook that answers `SET`/`SHOW` itself must sit behind
/// [`FailedTransactionGuard`] and the transaction hook: a failed
/// transaction has to reject the statement with `25P02` before the hook could
/// mutate session state, and in front of [`SetShowHook`] so it keeps first
/// claim on its own variables.
pub(crate) fn statement_hooks_with(
    connection_hooks: Vec<Arc<dyn QueryHook>>,
) -> Vec<Arc<dyn QueryHook>> {
    let mut hooks: Vec<Arc<dyn QueryHook>> = vec![
        Arc::new(ReadCommittedOnlyGuard), // new
        Arc::new(PortalCloseCleanup),     // new
        // The failed-transaction gate and the transaction hook run before the
        // cursor hook: a failed block must reject DECLARE/FETCH with `25P02`,
        // and COMMIT/ROLLBACK must close the block's cursors.
        Arc::new(FailedTransactionGuard), // new
        Arc::new(crate::transaction::LakeSoulTransactionHook),
        Arc::new(crate::cursor::CancellableCursorHook),
        // Fallback for any cursor statement the local hook did not claim; the
        // local hook is cancellation-aware and claims all three forms.
        Arc::new(CursorStatementHook),
    ];
    hooks.extend(connection_hooks);
    hooks.extend([
        // A write nested in a CTE has no supported execution path; refuse it
        // with `0A000` before DataFusion reports its planner gap as `XX000`.
        Arc::new(ModifyingCteGuard) as Arc<dyn QueryHook>, // new
        // After the transaction hook (a failed transaction must reject these
        // statements with `25P02` rather than apply them) and before the
        // upstream `SetShowHook`: that hook's `SET TIME ZONE` branch writes
        // through an owned `SessionContext::state()` clone and discards the
        // write, and its generic `SET` fallback ignores errors.
        Arc::new(SessionSettingsHook) as Arc<dyn QueryHook>, // new
        // psycopg2 checks pg_cursors before declaring a named cursor; the
        // catalog has no such relation, so answer it from the cursor store.
        Arc::new(crate::cursor::PgCursorsHook) as Arc<dyn QueryHook>,
        // pgjdbc's primary-key metadata query uses an unimplemented
        // information_schema set-returning function; answer its equivalent.
        Arc::new(crate::pg_compat::JdbcPrimaryKeysHook) as Arc<dyn QueryHook>,
        // SQLAlchemy's reflection queries unnest catalog vector columns and
        // join constraint tables that have no LakeSoul rows; answer the two
        // metadata queries from the table provider instead.
        Arc::new(crate::pg_compat::SqlAlchemyCatalogHook) as Arc<dyn QueryHook>,
        // psql \d and SQLAlchemy reflection use correlated scalar subqueries
        // in their column queries, which the pinned planner cannot execute.
        // Claim those catalog queries and answer their equivalent shape.
        Arc::new(crate::pg_compat::CatalogProjectionHook) as Arc<dyn QueryHook>,
        // ADBC's type resolver compares regproc columns to 0; the catalog
        // stores them as text names, so rewrite that predicate only.
        Arc::new(crate::pg_compat::AdbcTypeResolverHook) as Arc<dyn QueryHook>,
        // ADBC's catalog listing binds a text array literal, and its
        // constraint/statistics queries use catalog columns LakeSoul keeps
        // differently. Answer those shapes from the table provider.
        Arc::new(crate::pg_compat::AdbcMetadataHook) as Arc<dyn QueryHook>,
        // psql 18's publication probe has two unaliased NULL projections,
        // which DataFusion refuses; LakeSoul has no publications.
        Arc::new(crate::pg_compat::PgPublicationHook) as Arc<dyn QueryHook>,
        // The upstream `pg_settings` view only knows one row; answer queries
        // over it from the connection's real parameter map.
        Arc::new(crate::pg_settings::PgSettingsHook) as Arc<dyn QueryHook>,
        Arc::new(SetShowHook),
        Arc::new(ReadOnlyStatementGuard), // new
    ]);
    hooks
}

/// Removes the cancellation state of portals closed through SQL.
///
/// SQL `CLOSE name` and `CLOSE ALL` are answered by [`crate::cursor`], which
/// removes the cursor's portal from pgwire's store. A portal that the extended
/// protocol created (and whose statement the cancellation map keeps for cancel
/// requests) would otherwise stay registered forever. This hook runs before
/// the cursor hook and forgets what the closed portal kept; it never claims the
/// statement.
struct PortalCloseCleanup;

fn forget_closed_portal(statement: &Statement, client: &dyn HookClient) {
    let Statement::Close { cursor } = statement else {
        return;
    };
    let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
        return;
    };
    match cursor {
        CloseCursor::Specific { name } => session.cancellation.forget_portal(&name.value),
        CloseCursor::All => session.cancellation.forget_all_portals(),
    }
}

impl QueryHook for PortalCloseCleanup {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            forget_closed_portal(statement, client);
            None
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        _statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            // A portal's statement is registered when it executes, so parse time
            // has nothing to forget.
            None
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            forget_closed_portal(statement, client);
            None
        })
    }
}

/// Rejects transaction isolation levels the server cannot honor.
///
/// A read-only LakeSoul session has no multi-statement snapshot: every
/// statement re-reads the latest LakeSoul metadata, which is `READ COMMITTED`
/// behaviour. Accepting `REPEATABLE READ` or `SERIALIZABLE` would silently
/// deliver weaker guarantees than the client asked for, so those are refused
/// with SQLSTATE `0A000`.
struct ReadCommittedOnlyGuard;

impl ReadCommittedOnlyGuard {
    /// The error for an isolation request, or `None` when the statement asks
    /// for nothing this server refuses.
    fn isolation_response(
        statement: &Statement,
        client: &dyn ClientInfo,
    ) -> Option<PgWireError> {
        let level = Self::unsupported_isolation(statement)?;
        Some(if Self::level_changes_after_a_write(statement, client) {
            isolation_change_after_a_query()
        } else {
            isolation_error(&level)
        })
    }

    /// Whether PostgreSQL would answer `25001` to this isolation assignment.
    ///
    /// Only `SET TRANSACTION` is considered: `SET SESSION CHARACTERISTICS`
    /// sets the session default and `BEGIN` opens a block, so neither is
    /// "after a query" here. A block that staged a write has taken a metadata
    /// snapshot, which is what PostgreSQL's check keys on.
    fn level_changes_after_a_write(
        statement: &Statement,
        client: &dyn ClientInfo,
    ) -> bool {
        let Statement::Set(Set::SetTransaction { session: false, .. }) = statement else {
            return false;
        };
        let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
            return false;
        };
        let block = session.transaction.lock();
        block
            .as_ref()
            .is_some_and(|state| !state.pending.is_empty() || !state.ddl.is_empty())
    }

    /// The unsupported isolation level requested by `statement`, if any.
    fn unsupported_isolation(statement: &Statement) -> Option<String> {
        match statement {
            Statement::StartTransaction { modes, .. }
            // `SET TRANSACTION ISOLATION LEVEL ...` (and `SET SESSION
            // CHARACTERISTICS AS TRANSACTION ...`) parse as
            // `Set(SetTransaction { modes, .. })` in this sqlparser release.
            | Statement::Set(Set::SetTransaction { modes, .. }) => unsupported_mode(modes),
            // `SET default_transaction_isolation = ...` parses as an
            // ordinary assignment. The upstream `SET` hook acknowledges such
            // assignments without applying them, so they must be validated
            // here, before that hook claims the statement.
            Statement::Set(Set::SingleAssignment { variable, values, .. }) => {
                isolation_assignment(variable, values.iter())
            }
            Statement::Set(Set::MultipleAssignments { assignments }) => assignments
                .iter()
                .find_map(|assignment| {
                    isolation_assignment(
                        &assignment.name,
                        core::iter::once(&assignment.value),
                    )
                }),
            _ => None,
        }
    }
}

fn unsupported_mode(modes: &[TransactionMode]) -> Option<String> {
    modes.iter().find_map(|mode| match mode {
        TransactionMode::IsolationLevel(level)
            if *level != TransactionIsolationLevel::ReadCommitted =>
        {
            Some(level.to_string())
        }
        _ => None,
    })
}

/// Validates one GUC assignment. Returns the rejected isolation level when
/// `variable` is `default_transaction_isolation` and the assigned value
/// promises a level stronger than `READ COMMITTED`.
fn isolation_assignment<'a>(
    variable: &ObjectName,
    mut values: impl Iterator<Item = &'a Expr>,
) -> Option<String> {
    let name = variable.0.last()?.as_ident()?.value.to_lowercase();
    if name != "default_transaction_isolation" {
        return None;
    }
    values.find_map(|value| {
        let requested = match value {
            Expr::Value(literal) => literal.clone().into_string(),
            Expr::Identifier(ident) => Some(ident.value.clone()),
            _ => None,
        }?;
        rejected_default_isolation(&requested).map(str::to_string)
    })
}

/// Maps a textual default-isolation value to its PostgreSQL display name
/// when the value promises a level this server cannot honor.
/// `READ UNCOMMITTED` and the numeric aliases behave as `READ COMMITTED` in
/// PostgreSQL, and `DEFAULT` is this server's own default; all three are
/// accepted. Values that are not isolation levels at all stay with the
/// upstream `SET` handling (warn + acknowledged).
fn rejected_default_isolation(value: &str) -> Option<&'static str> {
    match value.trim().to_lowercase().as_str() {
        "read committed" | "read uncommitted" | "0" | "1" | "default" => None,
        "repeatable read" | "2" => Some("REPEATABLE READ"),
        "serializable" | "3" => Some("SERIALIZABLE"),
        _ => None,
    }
}

fn isolation_error(level: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        FEATURE_NOT_SUPPORTED.to_string(),
        format!(
            "isolation level {level} is not supported in a read-only LakeSoul \
             session: only READ COMMITTED is available"
        ),
    )))
}

/// PostgreSQL's `25001` for a level change once the block has a snapshot.
///
/// The message is PostgreSQL's own (`call_enum_check_hook`, `guc.c`): the
/// check keys on the GUC, not on the statement, so the text still says "before
/// any query" even though the level and the statement are already known.
fn isolation_change_after_a_query() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "25001".to_string(),
        "SET TRANSACTION ISOLATION LEVEL must be called before any query".to_string(),
    )))
}

/// Startup counterpart of the isolation guard: refuses connections whose
/// startup parameters request a default isolation level stronger than
/// `READ COMMITTED`. Clients pass it either as a plain startup GUC or
/// inside the libpq `options` string (`-c name=value ...`); both are
/// validated, because a session that starts under a promised-but-unhonored
/// isolation level cannot be repaired later by statement hooks.
pub(crate) fn rejected_startup_isolation(
    metadata: &HashMap<String, String>,
) -> Option<PgWireError> {
    let requested = metadata
        .get("default_transaction_isolation")
        .cloned()
        .or_else(|| {
            metadata.get("options").and_then(|options| {
                libpq_option("default_transaction_isolation", options)
            })
        })?;
    let level = rejected_default_isolation(&requested)?;
    Some(PgWireError::UserError(Box::new(ErrorInfo::new(
        "FATAL".to_string(),
        FEATURE_NOT_SUPPORTED.to_string(),
        format!(
            "startup parameter default_transaction_isolation = {requested} is not \
             supported in a read-only LakeSoul session: isolation level {level} \
             is not available, only READ COMMITTED"
        ),
    ))))
}

/// Extracts the value of `name` from libpq's `-c name=value` pairs in an
/// `options` startup string. Backslash escaping inside libpq options is not
/// supported; the GUC values relevant here (isolation level keywords or
/// their numeric aliases) contain no whitespace.
pub(crate) fn libpq_option(name: &str, options: &str) -> Option<String> {
    let mut tokens = options.split_whitespace();
    while let Some(token) = tokens.next() {
        let Some(rest) = token.strip_prefix("-c") else {
            continue;
        };
        let pair = if rest.is_empty() {
            tokens.next()
        } else {
            Some(rest)
        };
        let Some(pair) = pair else {
            break;
        };
        if let Some((candidate, value)) = pair.split_once('=')
            && candidate.eq_ignore_ascii_case(name)
        {
            return Some(value.to_string());
        }
    }
    None
}

impl QueryHook for ReadCommittedOnlyGuard {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move { Self::isolation_response(statement, client).map(Err) })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move { Self::isolation_response(statement, client).map(Err) })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        _session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move { Self::isolation_response(statement, client).map(Err) })
    }
}

/// Rejects a query whose CTE body modifies data.
///
/// `WITH changed AS (UPDATE ... RETURNING ...) SELECT ...` is valid
/// PostgreSQL but LakeSoul cannot execute a write nested in a CTE: the write
/// is claimed only as a top-level statement. Refusing the query here keeps the
/// failure a stable `0A000` instead of the planner's internal
/// `Query UPDATE ... not implemented yet` (`XX000`).
struct ModifyingCteGuard;

impl ModifyingCteGuard {
    fn modifies(statement: &Statement) -> bool {
        let query = match statement {
            Statement::Query(query) => query,
            Statement::Explain {
                statement: inner, ..
            } => match &**inner {
                Statement::Query(query) => query,
                _ => return false,
            },
            _ => return false,
        };
        query_has_modifying_cte(query)
    }
}

fn query_has_modifying_cte(query: &Query) -> bool {
    query.with.as_ref().is_some_and(|with| {
        with.cte_tables
            .iter()
            .any(|cte| query_has_modifying_cte(&cte.query))
    }) || body_has_modifying_cte(query.body.as_ref())
}

fn body_has_modifying_cte(body: &SetExpr) -> bool {
    match body {
        SetExpr::Insert(_)
        | SetExpr::Update(_)
        | SetExpr::Delete(_)
        | SetExpr::Merge(_) => true,
        SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Table(_) => false,
        SetExpr::Query(query) => query_has_modifying_cte(query),
        SetExpr::SetOperation { left, right, .. } => {
            body_has_modifying_cte(left) || body_has_modifying_cte(right)
        }
    }
}

impl QueryHook for ModifyingCteGuard {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(
            async move { Self::modifies(statement).then(|| Err(modifying_cte_error())) },
        )
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(
            async move { Self::modifies(statement).then(|| Err(modifying_cte_error())) },
        )
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        _session_context: &'a SessionContext,
        _client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(
            async move { Self::modifies(statement).then(|| Err(modifying_cte_error())) },
        )
    }
}

fn modifying_cte_error() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        FEATURE_NOT_SUPPORTED.to_string(),
        "a data-modifying statement inside a CTE is not supported: run the \
         modifying statement and the query separately"
            .to_string(),
    )))
}

/// Rejects every statement the read-only server does not support.
struct ReadOnlyStatementGuard;

impl ReadOnlyStatementGuard {
    /// Statements the server accepts: queries, `DESCRIBE <table>`,
    /// session-local `SET`/`SHOW`, `RESET`/`DISCARD ALL` and transaction
    /// control. Cursors are claimed by [`crate::cursor::CancellableCursorHook`];
    /// `EXPLAIN` is allowed only for a query, so `EXPLAIN INSERT` is rejected
    /// like the statement it wraps.
    fn allow(statement: &Statement) -> bool {
        match statement {
            Statement::Query(query) => !query_selects_into(query),
            Statement::ExplainTable { .. }
            | Statement::Set(_)
            | Statement::ShowVariable { .. }
            | Statement::ShowStatus { .. }
            | Statement::ShowVariables { .. }
            | Statement::ShowCatalogs { .. }
            | Statement::ShowTables { .. }
            | Statement::ShowColumns { .. }
            | Statement::ShowFunctions { .. }
            | Statement::ShowCreate { .. }
            | Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowObjects { .. }
            | Statement::ShowViews { .. }
            | Statement::ShowProcessList { .. }
            | Statement::ShowCharset { .. }
            | Statement::ShowCollation { .. }
            | Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::Close { .. }
            // Session settings can be restored; `SessionSettingsHook` applies
            // them (and refuses the untracked parameter / `DISCARD` variants
            // with their own SQLSTATE).
            | Statement::Reset(_) => true,
            // Writes are claimed by `InsertStatementHook` / `UpdateStatementHook`,
            // which execute them and map their violations to PostgreSQL
            // SQLSTATEs.
            Statement::Insert(_) => true,
            Statement::Update(_) => true,
            Statement::Delete(_) => true,
            Statement::Truncate { .. } => true,
            // DDL is claimed by `DdlStatementHook`, which refuses the
            // unsupported clauses itself.
            Statement::CreateTable(_)
            | Statement::CreateSchema { .. }
            | Statement::CreateView(_)
            | Statement::CreateDatabase { .. } => true,
            Statement::Drop { object_type, .. } => {
                matches!(
                    object_type,
                    ObjectType::Table
                        | ObjectType::View
                        | ObjectType::Schema
                        | ObjectType::Index
                )
            }
            Statement::Discard { object_type } => {
                matches!(object_type, DiscardObject::ALL)
            }
            Statement::Explain {
                statement: inner, ..
            } => {
                matches!(&**inner, Statement::Query(_))
            }
            _ => false,
        }
    }
}

/// DataFusion plans `SELECT ... INTO` as an in-memory table creation. It is a
/// session-local DDL bypass in a server that only supports LakeSoul DDL through
/// `DdlStatementHook`; refuse it explicitly instead of executing a memory table.
fn query_selects_into(query: &Query) -> bool {
    matches!(query.body.as_ref(), SetExpr::Select(select) if select.into.is_some())
}

/// Verb used in rejection messages.
fn verb(statement: &Statement) -> &'static str {
    match statement {
        Statement::Query(query) if query_selects_into(query) => "SELECT INTO",
        Statement::Insert { .. } => "INSERT",
        Statement::Update { .. } => "UPDATE",
        Statement::Delete { .. } => "DELETE",
        Statement::Merge { .. } => "MERGE",
        Statement::Copy { .. } | Statement::CopyIntoSnowflake { .. } => "COPY",
        Statement::Truncate { .. } => "TRUNCATE",
        Statement::Prepare { .. } => "PREPARE",
        Statement::Execute { .. } => "EXECUTE",
        Statement::Deallocate { .. } => "DEALLOCATE",
        Statement::Savepoint { .. } => "SAVEPOINT",
        Statement::ReleaseSavepoint { .. } => "RELEASE SAVEPOINT",
        Statement::Grant { .. } | Statement::Revoke { .. } | Statement::Deny { .. } => {
            "GRANT/REVOKE"
        }
        Statement::Drop { .. } => "DROP",
        Statement::CreateTable { .. } | Statement::CreateVirtualTable { .. } => {
            "CREATE TABLE"
        }
        Statement::CreateView { .. } => "CREATE VIEW",
        Statement::CreateSchema { .. } => "CREATE SCHEMA",
        Statement::CreateDatabase { .. } => "CREATE DATABASE",
        Statement::CreateIndex { .. } => "CREATE INDEX",
        Statement::AlterTable { .. } => "ALTER TABLE",
        Statement::Discard { object_type } => match object_type {
            DiscardObject::ALL => "DISCARD ALL",
            DiscardObject::PLANS => "DISCARD PLANS",
            DiscardObject::SEQUENCES => "DISCARD SEQUENCES",
            DiscardObject::TEMP => "DISCARD TEMP",
        },
        _ => "this statement",
    }
}

fn reject_message(statement: &Statement) -> String {
    match statement {
        // Unwrapped so `EXPLAIN INSERT` reports the statement it wraps instead
        // of "this statement".
        Statement::Explain {
            statement: inner, ..
        } => format!(
            "cannot execute EXPLAIN {} in a read-only LakeSoul session",
            verb(inner)
        ),
        other => format!(
            "cannot execute {} in a read-only LakeSoul session",
            verb(other)
        ),
    }
}

fn reject_error(statement: &Statement) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        FEATURE_NOT_SUPPORTED.to_string(),
        reject_message(statement),
    )))
}

impl QueryHook for ReadOnlyStatementGuard {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            if Self::allow(statement) {
                return None;
            }
            Some(Err(reject_error(statement)))
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            // Fail at Parse time: the client gets the read-only error before any
            // Bind/Execute instead of a DataFusion planning error.
            if Self::allow(statement) {
                return None;
            }
            Some(Err(reject_error(statement)))
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        _session_context: &'a SessionContext,
        _client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            // Defense in depth: unreachable while the parse hook rejects first,
            // but keeps the execute phase safe if hook ordering ever changes.
            if Self::allow(statement) {
                return None;
            }
            Some(Err(reject_error(statement)))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::DFSchema;
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
    use datafusion::prelude::SessionContext;
    use datafusion_postgres::DfSessionService;
    use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;
    use datafusion_postgres::pgwire;
    use datafusion_postgres::testing::MockClient;
    use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
    use pgwire::api::results::Response;
    use pgwire::api::stmt::QueryParser;
    use pgwire::error::PgWireError;

    use super::*;

    fn service() -> DfSessionService {
        DfSessionService::new_with_hooks(
            Arc::new(SessionContext::new()),
            statement_hooks_with(Vec::new()),
        )
    }

    fn dummy_plan() -> LogicalPlan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        })
    }

    fn sql_state(error: &PgWireError) -> Option<&str> {
        match error {
            PgWireError::UserError(info) => Some(info.code.as_str()),
            _ => None,
        }
    }

    async fn parse(service: &DfSessionService, sql: &str) -> PgWireResult<()> {
        let parser = <DfSessionService as ExtendedQueryHandler>::query_parser(service);
        let client = MockClient::new();
        parser.parse_sql(&client, sql, &[]).await.map(|_| ())
    }

    const REJECTED: &[&str] = &[
        "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1",
        "COPY t TO STDOUT",
        "COPY t FROM STDIN",
        "ALTER TABLE t ADD COLUMN b INT",
        "GRANT SELECT ON t TO u",
        "REVOKE SELECT ON t FROM u",
        "PREPARE p AS SELECT 1",
        "EXPLAIN INSERT INTO t VALUES (1)",
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        // Accepted by the read-only guard but refused by the session-settings
        // hook: these PostgreSQL behaviours are not implemented.
        "DISCARD PLANS",
        "DISCARD SEQUENCES",
        "DISCARD TEMP",
    ];

    const ALLOWED: &[&str] = &[
        "SELECT 1",
        "SELECT 1 WHERE 1 = 0",
        "WITH x AS (SELECT 1 AS a) SELECT * FROM x",
        "VALUES (1)",
        "EXPLAIN SELECT 1",
        "EXPLAIN ANALYZE SELECT 1",
        "SET a = 1",
        "SET TIME ZONE 'UTC'",
        "RESET ALL",
        "RESET timezone",
        "RESET statement_timeout",
        "DISCARD ALL",
        "SHOW server_version",
        "BEGIN",
        "BEGIN TRANSACTION READ ONLY",
        "BEGIN ISOLATION LEVEL READ COMMITTED",
        "START TRANSACTION READ ONLY",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "COMMIT",
        "ROLLBACK",
        // `CLOSE` is answered by the local cursor hook; the statement is
        // harmless even when no cursor exists.
        "CLOSE c",
    ];

    /// `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` are answered by their own
    /// hooks, which refuse the unsupported clauses themselves, so the guard
    /// must not claim them; `MERGE` and `EXPLAIN INSERT` stay rejected.
    #[test]
    fn writes_are_left_to_their_hooks() {
        use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        for (sql, allowed) in [
            ("INSERT INTO t VALUES (1)", true),
            ("INSERT INTO t (a) SELECT a FROM s", true),
            ("INSERT INTO t VALUES (1) ON CONFLICT (id) DO NOTHING", true),
            ("UPDATE t SET a = 1", true),
            ("DELETE FROM t", true),
            ("TRUNCATE t", true),
            ("EXPLAIN INSERT INTO t VALUES (1)", false),
        ] {
            let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(
                ReadOnlyStatementGuard::allow(&statements[0]),
                allowed,
                "sql: {sql}"
            );
        }
    }

    /// `CREATE TABLE`/`DROP TABLE` are answered by `DdlStatementHook` and
    /// `DROP INDEX` by `IndexStatementHook`; they refuse the unsupported
    /// clauses themselves, so the guard must not claim them; every other DDL
    /// statement stays rejected.
    #[test]
    fn ddl_is_left_to_the_ddl_hook() {
        use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        for (sql, allowed) in [
            ("CREATE TABLE t (a INT)", true),
            ("CREATE TABLE t AS SELECT 1", true),
            ("DROP TABLE t", true),
            ("DROP TABLE IF EXISTS t", true),
            ("DROP VIEW v", true),
            ("CREATE VIEW v AS SELECT 1", true),
            ("DROP INDEX i", true),
            ("ALTER TABLE t ADD COLUMN b INT", false),
            ("CREATE SCHEMA s", true),
        ] {
            let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(
                ReadOnlyStatementGuard::allow(&statements[0]),
                allowed,
                "sql: {sql}"
            );
        }
    }

    #[test]
    fn libpq_options_extract_search_path() {
        // psycopg2/dlt form: `-csearch_path=dataset,public`.
        assert_eq!(
            libpq_option("search_path", "-csearch_path=marts,public").as_deref(),
            Some("marts,public")
        );
        // Spaced form and case-insensitive name.
        assert_eq!(
            libpq_option("search_path", "-c Search_Path=marts").as_deref(),
            Some("marts")
        );
        assert_eq!(libpq_option("search_path", "-cstatement_timeout=5"), None);
        assert_eq!(libpq_option("search_path", ""), None);
    }

    #[tokio::test]
    async fn extended_parse_rejects_writes_and_ddl() {
        let service = service();
        for sql in REJECTED {
            let error = parse(&service, sql).await.expect_err(sql);
            assert_eq!(sql_state(&error), Some("0A000"), "sql: {sql}");
        }
    }

    #[tokio::test]
    async fn extended_parse_allows_queries_and_session_control() {
        let service = service();
        for sql in ALLOWED {
            parse(&service, sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    #[tokio::test]
    async fn simple_protocol_rejects_writes_before_execution() {
        let service = service();
        let mut client = MockClient::new();
        // The trailing statement of a batch is rejected as well, so no
        // statement after the first rejected one can ever execute.
        for sql in [
            "ALTER TABLE t ADD COLUMN b INT",
            "SELECT 1; MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
        ] {
            let error = <DfSessionService as SimpleQueryHandler>::do_query(
                &service,
                &mut client,
                sql,
            )
            .await
            .expect_err(sql);
            assert_eq!(sql_state(&error), Some("0A000"), "sql: {sql}");
        }
    }

    #[tokio::test]
    async fn simple_protocol_allows_queries() {
        let service = service();
        let mut client = MockClient::new();
        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "SELECT 1; SELECT 2",
        )
        .await
        .expect("SELECT statements should run");
        assert_eq!(responses.len(), 2);
        assert!(matches!(responses[0], Response::Query(_)));
    }

    #[tokio::test]
    async fn unsupported_isolation_level_is_named_in_the_error() {
        let service = service();
        let error = parse(&service, "BEGIN ISOLATION LEVEL SERIALIZABLE")
            .await
            .expect_err("SERIALIZABLE must be rejected");
        assert_eq!(sql_state(&error), Some("0A000"));
        let message = match error {
            PgWireError::UserError(info) => info.message,
            other => panic!("unexpected error: {other:?}"),
        };
        assert!(message.contains("SERIALIZABLE"), "{message}");
    }

    #[tokio::test]
    async fn default_isolation_assignment_is_guarded() {
        // `SET default_transaction_isolation = ...` parses as
        // `Set::SingleAssignment`, which `unsupported_isolation` must also
        // validate: the upstream `SET` hook reports success without applying
        // the setting, so a later plain `BEGIN` would silently run with
        // weaker isolation semantics than the client asked for.
        let service = service();
        for sql in [
            "SET default_transaction_isolation = 'serializable'",
            "SET default_transaction_isolation = 'repeatable read'",
            "SET default_transaction_isolation TO 'repeatable read'",
            "SET SESSION default_transaction_isolation TO 'serializable'",
            "SET LOCAL default_transaction_isolation = 'serializable'",
        ] {
            let error = parse(&service, sql).await.expect_err(sql);
            assert_eq!(sql_state(&error), Some("0A000"), "sql: {sql}");
        }
        // The read-committed default stays assignable.
        for sql in [
            "SET default_transaction_isolation = 'read committed'",
            "SET SESSION default_transaction_isolation TO 'read committed'",
        ] {
            parse(&service, sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    #[tokio::test]
    async fn simple_protocol_rejects_default_isolation_assignment() {
        let service = service();
        let mut client = MockClient::new();
        let error = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "SET default_transaction_isolation = 'serializable'",
        )
        .await
        .expect_err("serializable default must be rejected, not acknowledged");
        assert_eq!(sql_state(&error), Some("0A000"));
    }

    #[tokio::test]
    async fn rejected_default_isolation_assignment_keeps_session_usable() {
        // A rejected `SET` is a plain statement error, not an aborted
        // transaction: the session stays usable for reads afterwards.
        let service = service();
        let mut client = MockClient::new();
        let error = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "SET default_transaction_isolation = 'serializable'",
        )
        .await
        .expect_err("serializable default must be rejected");
        assert_eq!(sql_state(&error), Some("0A000"));

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "SELECT 1",
        )
        .await
        .expect("session must stay usable after a rejected SET");
        assert!(matches!(responses[0], Response::Query(_)));
    }

    #[tokio::test]
    async fn extended_execute_phase_rejects_writes() {
        // Second line of defense behind the parse hook: feed a write
        // statement straight into the execute-phase hook.
        let statements = PostgresCompatibilityParser::new()
            .parse("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE")
            .expect("parse");
        let statement = statements.first().expect("statement");
        let mut client = MockClient::new();
        let context = SessionContext::new();

        let result = ReadOnlyStatementGuard
            .handle_extended_query(
                statement,
                &dummy_plan(),
                &ParamValues::List(vec![]),
                &context,
                &mut client,
            )
            .await
            .expect("write statement must be rejected");
        assert_eq!(sql_state(&result.unwrap_err()), Some("0A000"));
    }
}
