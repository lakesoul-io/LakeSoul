// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Connection-local `SET TIME ZONE` and `RESET`/`DISCARD` handling.
//!
//! The upstream `SetShowHook` answers `SET TIME ZONE` by writing the
//! execution time zone through [`SessionContext::state`], which returns an
//! owned clone of the session state: the write is discarded. Its fallback for
//! every other `SET` also swallows execution errors and still reports success.
//! [`SessionSettingsHook`] is installed before that hook, so the time zone is
//! written through [`SessionContext::state_ref`] instead — the same
//! write-through path the pgvector `ivfflat.probes` hook already uses — and an
//! invalid zone is a real statement error. It runs after the upstream
//! transaction hook: in a failed transaction (`25P02`) none of these
//! statements is applied; [`FailedTransactionGuard`] rejects them first.
//!
//! [`FailedTransactionGuard`]: crate::failed_transaction::FailedTransactionGuard
//!
//! The hook also answers the session-reset statements, which the read-only
//! guard used to reject outright:
//!
//! * `RESET ALL` and `DISCARD ALL` restores the connection's startup state
//!   captured in [`SessionDefaults`]: the whole `SessionConfig` (time zone,
//!   every `datafusion.*` option, the vector-search extension) plus the
//!   connection metadata the `SET` hooks maintain (`timezone`,
//!   `statement_timeout_ms`, `search_path`, date/interval/bytea styles,
//!   `extra_float_digits`, `application_name`).
//! * `RESET <parameter>` restores one of those settings. Parameters this
//!   server does not track are rejected with `42704` instead of being
//!   acknowledged as a silent no-op: an unacknowledged reset cannot leave
//!   stale tracked state behind.
//! * `DISCARD PLANS`, `DISCARD SEQUENCES` and `DISCARD TEMP` are refused with
//!   `0A000`. They are distinct PostgreSQL behaviours (plan-cache, sequence
//!   and temporary-object cleanup) that this server does not implement, so
//!   acknowledging them would claim effects that never happen.
//!
//! Boundaries kept deliberately:
//!
//! * Session settings follow transaction blocks
//!   ([`crate::transaction_settings`]): ordinary `SET`/`RESET` survives
//!   `COMMIT`, `ROLLBACK`/failed-`COMMIT`/savepoint restore the snapshot,
//!   and `SET LOCAL` expires with the block (per setting, so an ordinary
//!   `SET` of another setting is not reverted). This covers `TimeZone`,
//!   `search_path`, `statement_timeout`, the tracked metadata styles,
//!   `datafusion.*`, `ivfflat.probes`, `lakesoul.*`, `row_security` and
//!   `set_config` values. Outside a block, `SET LOCAL` validates its value,
//!   warns with `25P01` and changes nothing, as PostgreSQL does. `SET GLOBAL`
//!   stays refused, and `SET LOCAL datafusion.runtime.*` is `0A000` because
//!   the `RuntimeEnv` is not part of the connection snapshot.
//! * Time zones are IANA names (and the aliases the time-zone database
//!   resolves, including `UTC`). Numeric offsets and `INTERVAL` forms are
//!   refused with `22023` instead of being stored as strings the query engine
//!   cannot render.
//! * `RESET TIME ZONE` is a PostgreSQL multi-word parameter name that
//!   sqlparser 0.62 cannot parse as one statement (`parse_object_name` stops
//!   after `TIME`). A single-statement `RESET TIME ZONE` is rewritten to
//!   `RESET timezone` before parsing ([`rewrite_reset_time_zone`]); in a
//!   multi-statement batch the unrewritten form remains a syntax error.
//! * `DISCARD ALL` restores every setting the server tracks, closes
//!   server-side cursors and portals (`CLOSE ALL`), and deallocates named
//!   prepared statements (`DEALLOCATE ALL`). SQL `PREPARE` is still refused.
//! * `DEALLOCATE [PREPARE] { name | ALL }` drops protocol-prepared statements
//!   from pgwire's store and the connection's per-statement tracking, leaving
//!   the unnamed statement and open portals alone.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, SecondsFormat, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::config::{ConfigEntry, ConfigField, ConfigOptions};
use datafusion::common::{DFSchema, ParamValues, ToDFSchema};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{
    ContextModifier, DiscardObject, Expr, Ident, ObjectName, Reset, ResetStatement, Set,
    Statement,
};
use datafusion_postgres::QueryHook;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use lakesoul_common::misc::TimeZone;
use parking_lot::Mutex;
use pgwire::api::results::{
    DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag,
};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, DEFAULT_NAME, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;

use crate::cancel::STATEMENT_TIMEOUT_KEY;
use crate::pg_error::user_error;
use crate::pg_settings::{PgParameters, TIME_TRAVEL_PARAMETER, description, show_name};
use crate::server::{ConnectionSession, session_not_initialized};
use crate::session::PgSession;
use crate::transaction_settings::{
    SettingKey, note_local_assignment, note_session_assignment,
    note_session_assignment_all, setting_key_for_name, warn_set_local_outside_block,
};

/// SQLSTATE of a rejected statement.
const FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE of an invalid parameter value.
const INVALID_PARAMETER_VALUE: &str = "22023";
/// SQLSTATE of an unrecognized configuration parameter.
const UNDEFINED_OBJECT: &str = "42704";

/// Client metadata key the upstream `SET TIME ZONE` path and `SHOW TimeZone`
/// use. Mirrors `datafusion_postgres::client`'s private constant: the hook
/// must write the same key, or the two paths disagree.
pub(crate) const TIMEZONE_METADATA_KEY: &str = "timezone";
/// Client metadata key for `search_path`, seeded from the session settings.
pub(crate) const SEARCH_PATH_METADATA_KEY: &str = "search_path";
/// The value PostgreSQL reports for an unset session time zone.
const DEFAULT_TIME_ZONE: &str = "UTC";

/// Connection metadata the `SET` hooks can change. [`SessionDefaults`] records
/// the startup value of each key; `RESET ALL` restores exactly these.
pub(crate) const TRACKED_METADATA: &[&str] = &[
    TIMEZONE_METADATA_KEY,
    STATEMENT_TIMEOUT_KEY,
    SEARCH_PATH_METADATA_KEY,
    "datestyle",
    "intervalstyle",
    "bytea_output",
    "extra_float_digits",
    "application_name",
    DEFAULT_READ_ONLY_PARAMETER,
];

/// Counts the session-setting changes of one connection and remembers the
/// generation each prepared statement was planned under.
///
/// A logical plan embeds session settings: `CAST(x AS TIMESTAMPTZ)` resolves
/// its target type with the time zone current when the statement is planned.
/// PostgreSQL executes a prepared statement with the settings current at
/// execution, so a plan made before a `SET` must be made again. The executor
/// compares the two generations and replans only when they differ.
#[derive(Debug, Default)]
pub(crate) struct SettingsGeneration {
    current: AtomicU64,
    planned_at: Mutex<HashMap<String, u64>>,
    /// ACL view version each prepared statement was planned against. The view
    /// is shared by all connections of a user/domain pair, so a peer can
    /// refresh it without this connection seeing a local `changed` flag.
    acl_at: Mutex<HashMap<String, u64>>,
}

impl SettingsGeneration {
    /// The generation a statement planned now belongs to.
    pub(crate) fn current(&self) -> u64 {
        self.current.load(Ordering::SeqCst)
    }

    /// A setting changed: every plan made before this point is stale.
    pub(crate) fn bump(&self) {
        self.current.fetch_add(1, Ordering::SeqCst);
    }

    /// Remember the generation `statement` was planned under.
    pub(crate) fn record(&self, statement: &str) {
        self.planned_at
            .lock()
            .insert(statement.to_string(), self.current());
    }

    /// True when `statement`'s plan predates the current settings.
    pub(crate) fn needs_replan(&self, statement: &str) -> bool {
        self.planned_at
            .lock()
            .get(statement)
            .is_none_or(|planned_at| *planned_at != self.current())
    }

    /// Remember the shared ACL version `statement` was planned against.
    pub(crate) fn record_acl(&self, statement: &str, version: u64) {
        self.acl_at.lock().insert(statement.to_string(), version);
    }

    /// True when the ACL view changed since `statement` was planned, no matter
    /// which connection performed the refresh.
    pub(crate) fn acl_changed(&self, statement: &str, version: u64) -> bool {
        self.acl_at
            .lock()
            .get(statement)
            .is_some_and(|planned_at| *planned_at != version)
    }

    /// Whether anything is recorded for `statement`.
    pub(crate) fn tracks(&self, statement: &str) -> bool {
        self.planned_at.lock().contains_key(statement)
            || self.acl_at.lock().contains_key(statement)
    }

    /// The connection no longer holds `statement`.
    pub(crate) fn forget(&self, statement: &str) {
        self.planned_at.lock().remove(statement);
        self.acl_at.lock().remove(statement);
    }

    /// Drops tracking for every named prepared statement, returning the removed
    /// names. The unnamed statement (`DEFAULT_NAME`) stays.
    pub(crate) fn forget_named(&self) -> Vec<String> {
        let mut removed = Vec::new();
        self.planned_at.lock().retain(|name, _| {
            if name == DEFAULT_NAME {
                true
            } else {
                removed.push(name.clone());
                false
            }
        });
        self.acl_at.lock().retain(|name, _| {
            if name == DEFAULT_NAME {
                true
            } else {
                removed.push(name.clone());
                false
            }
        });
        removed
    }
}

/// Startup state of one connection, captured once after the session is built.
///
/// `RESET ALL`/`DISCARD ALL` restore it wholesale; `RESET <parameter>`
/// restores the matching part. Nothing here is shared between connections.
#[derive(Clone)]
pub(crate) struct SessionDefaults {
    config: SessionConfig,
    metadata: Vec<(&'static str, Option<String>)>,
    search_path: Vec<String>,
}

impl SessionDefaults {
    /// Snapshot the connection's startup configuration and the tracked client
    /// metadata. Must run before the first statement of the connection.
    pub(crate) fn capture(
        context: &SessionContext,
        metadata: &HashMap<String, String>,
        search_path: Vec<String>,
    ) -> Self {
        Self {
            config: context.state().config().clone(),
            metadata: TRACKED_METADATA
                .iter()
                .map(|key| (*key, metadata.get(*key).cloned()))
                .collect(),
            search_path,
        }
    }

    /// The captured startup metadata value of a tracked key, if any.
    pub(crate) fn metadata_default(&self, key: &str) -> Option<Option<String>> {
        self.metadata
            .iter()
            .find(|(tracked, _)| *tracked == key)
            .map(|(_, value)| value.clone())
    }

    /// Restore every tracked setting.
    fn restore_all(
        &self,
        context: &SessionContext,
        settings: &std::sync::Arc<parking_lot::RwLock<crate::session::SessionSettings>>,
        metadata: &mut HashMap<String, String>,
    ) -> PgWireResult<()> {
        let config = self.config.clone();
        write_config(context, move |current| {
            *current = config;
            Ok(())
        })?;
        settings.write().search_path = self.search_path.clone();
        for (key, value) in &self.metadata {
            restore_metadata_key(metadata, key, value.as_deref());
        }
        Ok(())
    }

    /// Restore one tracked parameter, or reject it when this server does not
    /// track it.
    fn restore_parameter(
        &self,
        name: &str,
        context: &SessionContext,
        settings: &std::sync::Arc<parking_lot::RwLock<crate::session::SessionSettings>>,
        metadata: &mut HashMap<String, String>,
    ) -> PgWireResult<()> {
        let name = name.to_lowercase();
        match name.as_str() {
            // `timezone`, `time.zone` and DataFusion's canonical key are the
            // same setting; restoring it must also restore the metadata the
            // `SHOW` path reads.
            _ if is_time_zone_parameter(&name) => {
                let zone = self.config.options().execution.time_zone.clone();
                write_config(context, move |current| {
                    current.options_mut().execution.time_zone = zone;
                    Ok(())
                })?;
                self.restore_metadata_key(metadata, TIMEZONE_METADATA_KEY);
                return Ok(());
            }
            "statement_timeout" => {
                self.restore_metadata_key(metadata, STATEMENT_TIMEOUT_KEY);
                return Ok(());
            }
            "row_security" => return Ok(()),
            "search_path" => {
                settings.write().search_path = self.search_path.clone();
                self.restore_metadata_key(metadata, &name);
                return Ok(());
            }
            // `default_transaction_read_only` is kept in the metadata by both
            // `SET` and `SET SESSION CHARACTERISTICS`; the next `BEGIN`
            // reads it from there.
            "datestyle"
            | "intervalstyle"
            | "bytea_output"
            | "extra_float_digits"
            | "application_name"
            | "default_transaction_read_only" => {
                self.restore_metadata_key(metadata, &name);
                return Ok(());
            }
            // Stored in `PgParameters`, not in the session config; the
            // caller already reset the override.
            TIME_TRAVEL_PARAMETER => return Ok(()),
            // Also stored in `PgParameters`; the caller already reset it.
            crate::transaction::IDLE_TIMEOUT_PARAMETER => return Ok(()),
            // pgvector spells the vector-search probe count as
            // `ivfflat.probes`; both names address the same option.
            "ivfflat.probes" => {
                self.restore_config_key("lakesoul_vector_search.nprobe", context)?;
                return Ok(());
            }
            _ if name.starts_with("datafusion.runtime.") => {
                // Runtime options live in the `RuntimeEnv`, which the session
                // config snapshot cannot restore. Refuse rather than claim one.
                return Err(feature_not_supported(format!(
                    "RESET {name} is not supported: runtime options are not \
                     part of the connection's resettable session settings"
                )));
            }
            _ => {}
        }
        self.restore_config_key(&name, context)
    }

    fn restore_metadata_key(&self, metadata: &mut HashMap<String, String>, key: &str) {
        let value = self
            .metadata
            .iter()
            .find(|(tracked, _)| *tracked == key)
            .and_then(|(_, value)| value.as_deref());
        restore_metadata_key(metadata, key, value);
    }

    /// Restore one DataFusion/extension configuration option from the startup
    /// snapshot.
    ///
    /// The value is set back through the namespaced spelling (see
    /// [`config_entry`]). Options whose startup value was `None` fall back to
    /// DataFusion's default, the only representation of an unset value
    /// available through `ConfigOptions::reset`.
    fn restore_config_key(
        &self,
        key: &str,
        context: &SessionContext,
    ) -> PgWireResult<()> {
        let entry = config_entry(self.config.options(), key)
            .ok_or_else(|| unrecognized_parameter(key))?;
        let config_key = key.to_string();
        match &entry.value {
            Some(value) => {
                let value = value.clone();
                write_config(context, move |current| {
                    current.options_mut().set(&config_key, &value)
                })
            }
            None => write_config(context, move |current| {
                current.options_mut().reset(&config_key)
            }),
        }
    }
}

/// Write the connection's startup metadata into the client metadata before the
/// first statement, so `SHOW` and `RESET` agree with the execution settings.
pub(crate) fn initialize_client_metadata(
    session: &PgSession,
    metadata: &mut HashMap<String, String>,
) {
    let time_zone = session
        .context
        .state()
        .config()
        .options()
        .execution
        .time_zone
        .as_ref()
        .map(|time_zone| time_zone.as_str().to_string())
        .unwrap_or_else(|| DEFAULT_TIME_ZONE.to_string());
    metadata.insert(TIMEZONE_METADATA_KEY.to_string(), time_zone);
    let settings = session.settings.read();
    metadata.insert(
        SEARCH_PATH_METADATA_KEY.to_string(),
        settings.search_path.join(", "),
    );
    match settings.statement_timeout {
        Some(timeout) => {
            metadata.insert(
                STATEMENT_TIMEOUT_KEY.to_string(),
                timeout.as_millis().to_string(),
            );
        }
        None => {
            metadata.remove(STATEMENT_TIMEOUT_KEY);
        }
    }
}

/// The entry of one DataFusion or extension option.
///
/// `ConfigOptions::entries` reports extension fields without their namespace
/// (`nprobe`, not `lakesoul_vector_search.nprobe`), so a namespaced name also
/// matches an entry that has only its last segment.
pub(crate) fn config_entry(options: &ConfigOptions, key: &str) -> Option<ConfigEntry> {
    let field = key.rsplit_once('.').map_or(key, |(_, field)| field);
    let mut entries = options.entries();
    let index = entries
        .iter()
        .position(|entry| entry.key.eq_ignore_ascii_case(key))
        .or_else(|| {
            entries
                .iter()
                .position(|entry| entry.key.eq_ignore_ascii_case(field))
        })?;
    Some(entries.swap_remove(index))
}

/// Restore a tracked metadata key from its startup value.
pub(crate) fn restore_metadata_key(
    metadata: &mut HashMap<String, String>,
    key: &str,
    value: Option<&str>,
) {
    match value {
        Some(value) => {
            metadata.insert(key.to_string(), value.to_string());
        }
        None => {
            metadata.remove(key);
        }
    }
}

/// Mutate the session configuration through the write-through state lock and
/// refresh the UDFs that cache configuration values.
///
/// This mirrors `SessionContext::set_variable`, whose UDF refresh is what makes
/// `now()`/`current_date` observe a new time zone immediately.
pub(crate) fn write_config(
    context: &SessionContext,
    mutate: impl FnOnce(&mut SessionConfig) -> datafusion::error::Result<()>,
) -> PgWireResult<()> {
    // `state_ref()` returns an owned `Arc`; binding it keeps the lock alive
    // for as long as the guard is used.
    let state_ref = context.state_ref();
    let mut state = state_ref.write();
    mutate(state.config_mut()).map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let updated: Vec<_> = {
        let options = state.config().options();
        state
            .scalar_functions()
            .values()
            .filter_map(|udf| udf.inner().with_updated_config(options).map(Arc::new))
            .collect()
    };
    for udf in updated {
        state
            .register_udf(udf)
            .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    }
    Ok(())
}

/// The `SET`/`RESET`/`DISCARD` hook installed before the upstream
/// `SetShowHook`.
pub(crate) struct SessionSettingsHook;

impl SessionSettingsHook {
    /// `SET [SESSION] TIME ZONE ...`, `SET LOCAL TIME ZONE ...` and
    /// `SET [SESSION] timezone =|TO ...`.
    async fn handle_set(
        set: &Set,
        context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        match set {
            Set::SetRole {
                context_modifier,
                role_name,
            } => Some(
                assign_role(context, client, *context_modifier, role_name.as_ref()).await,
            ),
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } if !*hivevar
                && normalized_parameter(variable)
                    .eq_ignore_ascii_case("row_security") =>
            {
                Some(assign_row_security(*scope, values, client).await)
            }
            Set::SingleAssignment {
                scope,
                hivevar: false,
                variable,
                values,
            } if normalized_parameter(variable)
                .eq_ignore_ascii_case(crate::transaction::IDLE_TIMEOUT_PARAMETER) =>
            {
                Some(assign_idle_timeout(scope, values, client).await)
            }
            Set::SingleAssignment {
                scope,
                hivevar: false,
                variable,
                values,
            } if normalized_parameter(variable)
                .eq_ignore_ascii_case(DEFAULT_READ_ONLY_PARAMETER) =>
            {
                Some(assign_default_read_only(scope, values, client).await)
            }
            Set::SetTimeZone { local, value } => {
                if *local {
                    return Some(assign_local_time_zone(value, context, client).await);
                }
                // sqlparser collapses `SET SESSION TIME ZONE` (and `SET
                // GLOBAL TIME ZONE`) onto this variant with `local: false`;
                // only `LOCAL` is distinguishable.
                note_session_assignment(client, SettingKey::TimeZone);
                Some(assign_time_zone(value, context, client).await)
            }
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } if !*hivevar
                && normalized_parameter(variable)
                    .eq_ignore_ascii_case(TIME_TRAVEL_PARAMETER) =>
            {
                Some(assign_time_travel(scope, values, client).await)
            }
            Set::SingleAssignment {
                scope,
                hivevar: false,
                variable,
                values,
            } if {
                let name = normalized_parameter(variable);
                name.eq_ignore_ascii_case("search_path")
                    || name.eq_ignore_ascii_case("schema")
            } =>
            {
                Some(assign_search_path(*scope, values, client).await)
            }
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } if !*hivevar && is_timezone_variable(variable) => {
                let local = match scope {
                    None | Some(ContextModifier::Session) => false,
                    Some(ContextModifier::Local) => true,
                    Some(ContextModifier::Global) => {
                        return Some(Err(feature_not_supported(
                            "SET GLOBAL is not supported: use SET or SET SESSION"
                                .to_string(),
                        )));
                    }
                };
                if values.len() != 1 {
                    let joined = values
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Some(Err(invalid_time_zone_value(
                        &joined,
                        Some("expected a single time zone name"),
                    )));
                }
                if local {
                    return Some(
                        assign_local_time_zone(&values[0], context, client).await,
                    );
                }
                note_session_assignment(client, SettingKey::TimeZone);
                Some(assign_time_zone(&values[0], context, client).await)
            }
            Set::SingleAssignment {
                scope: Some(ContextModifier::Local),
                hivevar: false,
                variable,
                values,
            } => {
                let name = normalized_parameter(variable);
                match setting_key_for_name(&name) {
                    Some(SettingKey::TimeZone) => {
                        if values.len() != 1 {
                            let joined = values
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join(", ");
                            return Some(Err(invalid_time_zone_value(
                                &joined,
                                Some("expected a single time zone name"),
                            )));
                        }
                        Some(assign_local_time_zone(&values[0], context, client).await)
                    }
                    Some(SettingKey::Config(key)) => {
                        Some(assign_local_config(&key, values, context, client).await)
                    }
                    Some(SettingKey::Metadata(name)) => {
                        Some(assign_metadata(&name, values, true, client).await)
                    }
                    Some(SettingKey::StatementTimeout) => {
                        Some(assign_local_statement_timeout(values, client).await)
                    }
                    Some(SettingKey::Parameter(name)) => {
                        Some(assign_local_parameter(&name, values, client).await)
                    }
                    // Handled by their dedicated arms above or by another
                    // hook; a local scope for an unknown parameter stays an
                    // upstream planner error.
                    _ => None,
                }
            }
            Set::SingleAssignment {
                scope: Some(ContextModifier::Global),
                hivevar: false,
                variable,
                ..
            } => {
                let name = normalized_parameter(variable);
                setting_key_for_name(&name).map(|_| {
                    Err(feature_not_supported(
                        "SET GLOBAL is not supported: use SET or SET SESSION".to_string(),
                    ))
                })
            }
            Set::SingleAssignment {
                scope: None | Some(ContextModifier::Session),
                hivevar: false,
                variable,
                values,
            } => {
                let name = normalized_parameter(variable);
                match setting_key_for_name(&name) {
                    Some(SettingKey::Metadata(name)) => {
                        Some(assign_metadata(&name, values, false, client).await)
                    }
                    Some(SettingKey::StatementTimeout) => {
                        Some(assign_statement_timeout(values, client))
                    }
                    Some(key) => {
                        note_session_assignment(client, key);
                        // The upstream `SetShowHook`/DataFusion applies the
                        // assignment.
                        None
                    }
                    None => None,
                }
            }
            _ => None,
        }
    }

    /// `SHOW <parameter>` and `SHOW ALL`.
    ///
    /// The values come from the connection's [`PgParameters`], with the
    /// client metadata the upstream `SET` path maintains merged on top. An
    /// unknown parameter returns `None` so the upstream hook keeps its
    /// existing (empty) answer.
    fn handle_show(
        variable: &[Ident],
        client: &dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        let session = client.session_extensions().get::<ConnectionSession>()?;
        let parameters = &session.session.parameters;
        if variable.len() == 1 && variable[0].value.eq_ignore_ascii_case("all") {
            let search_path = session.session.settings.read().search_path.clone();
            return Some(show_all_response(parameters, &search_path, client));
        }
        let name = show_name(variable)?;
        let value = if name.eq_ignore_ascii_case("search_path") {
            crate::search_path::format_search_path(
                &session.session.settings.read().search_path,
            )
        } else {
            parameters.display_value(client, name)
        };
        Some(show_response(name, &value))
    }
}

/// Apply `SET search_path` / `SET SCHEMA`.
///
/// The path is connection-local state; the outer `SessionSettingsHook` bumps
/// the settings generation for every `SET`, so prepared statements are
/// replanned against the new path.
async fn assign_search_path(
    scope: Option<ContextModifier>,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if matches!(scope, Some(ContextModifier::Global)) {
        return Err(feature_not_supported(
            "SET GLOBAL search_path is not supported: use SET or SET SESSION".to_string(),
        ));
    }
    let session = client
        .session_extensions()
        .get::<ConnectionSession>()
        .ok_or_else(session_not_initialized)?;
    let path = match crate::search_path::parse_search_path_values(values)? {
        Some(path) => path,
        None => session.defaults.search_path.clone(),
    };
    match scope {
        Some(ContextModifier::Local) => {
            if !note_local_assignment(client, SettingKey::SearchPath) {
                warn_set_local_outside_block(client).await?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
        }
        _ => note_session_assignment(client, SettingKey::SearchPath),
    }
    let display = crate::search_path::format_search_path(&path);
    session.session.settings.write().search_path = path;
    session
        .session
        .parameters
        .set("search_path", display.as_str());
    client
        .metadata_mut()
        .insert(SEARCH_PATH_METADATA_KEY.to_string(), display);
    Ok(Response::Execution(Tag::new("SET")))
}

impl SessionSettingsHook {
    async fn handle_reset(
        ResetStatement { reset }: &ResetStatement,
        context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        let settings = client
            .session_extensions()
            .get::<ConnectionSession>()
            .map(|session| Arc::clone(&session.session.settings))
            .ok_or_else(crate::server::session_not_initialized)?;
        if let Reset::ConfigurationParameter(variable) = reset
            && normalized_parameter(variable).eq_ignore_ascii_case("role")
        {
            assign_role(context, client, None, None).await?;
            return Ok(Response::Execution(Tag::new("RESET")));
        }
        if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
            match reset {
                Reset::ALL => session.session.parameters.reset_all(),
                Reset::SessionAuthorization => {}
                Reset::ConfigurationParameter(variable) => {
                    session
                        .session
                        .parameters
                        .reset(&normalized_parameter(variable));
                }
            }
        }
        if matches!(reset, Reset::ALL)
            || matches!(
                reset,
                Reset::ConfigurationParameter(variable)
                    if normalized_parameter(variable)
                        .eq_ignore_ascii_case("row_security")
            )
        {
            reset_row_security(client);
        }
        match reset {
            Reset::ALL => {
                let defaults = session_defaults(client)?;
                defaults.restore_all(context, &settings, client.metadata_mut())?;
                note_session_assignment_all(client);
                Ok(Response::Execution(Tag::new("RESET")))
            }
            Reset::SessionAuthorization => Err(crate::ddl::feature_not_supported(
                "RESET SESSION AUTHORIZATION is not supported".to_string(),
            )),
            Reset::ConfigurationParameter(variable) => {
                let name = normalized_parameter(variable);
                let defaults = session_defaults(client)?;
                defaults.restore_parameter(
                    &name,
                    context,
                    &settings,
                    client.metadata_mut(),
                )?;
                if let Some(key) = setting_key_for_name(&name) {
                    note_session_assignment(client, key);
                }
                Ok(Response::Execution(Tag::new("RESET")))
            }
        }
    }

    /// `DISCARD ALL`; every other form is refused.
    async fn handle_discard(
        object_type: &DiscardObject,
        context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        let settings = client
            .session_extensions()
            .get::<ConnectionSession>()
            .map(|session| Arc::clone(&session.session.settings))
            .ok_or_else(crate::server::session_not_initialized)?;
        match object_type {
            DiscardObject::ALL => {
                if let Some(session) =
                    client.session_extensions().get::<ConnectionSession>()
                {
                    // DISCARD ALL resets every parameter, including the
                    // connection-local overrides `SET`/`set_config` wrote,
                    // and returns the session to its token user.
                    session.session.parameters.reset_all();
                }
                if crate::acl::pg_acl(context).is_some() {
                    assign_role(context, client, None, None).await?;
                }
                reset_row_security(client);
                let defaults = session_defaults(client)?;
                defaults.restore_all(context, &settings, client.metadata_mut())?;
                crate::cursor::close_all(client);
                deallocate_all(client);
                Ok(Response::Execution(Tag::new("DISCARD ALL")))
            }
            other => Err(feature_not_supported(format!(
                "DISCARD {other} is not supported: this server implements \
                 DISCARD ALL only"
            ))),
        }
    }

    /// `DEALLOCATE [PREPARE] { name | ALL }`.
    fn handle_deallocate(
        name: &Ident,
        client: &mut dyn HookClient,
    ) -> PgWireResult<Response> {
        if is_deallocate_all(name) {
            deallocate_all(client);
            return Ok(Response::Execution(Tag::new("DEALLOCATE ALL")));
        }
        let target = deallocate_target(name)?;
        if target == DEFAULT_NAME
            || client.portal_store().get_statement(&target).is_none()
        {
            return Err(user_error(
                "26000",
                format!("prepared statement \"{target}\" does not exist"),
            ));
        }
        client.portal_store().rm_statement(&target);
        if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
            session.settings.forget(&target);
            session.cancellation.forget_statement(&target);
        }
        Ok(Response::Execution(Tag::new("DEALLOCATE")))
    }

    /// Response for statements claimed at Parse time.
    pub(crate) fn placeholder_plan() -> LogicalPlan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        })
    }
}

/// Apply `SET ROLE role` / `SET ROLE NONE` to the connection. The token user
/// remains `session_user`; `current_user`, the ACL entry and row policies use
/// the selected role.
async fn assign_role(
    context: &SessionContext,
    client: &mut dyn HookClient,
    modifier: Option<ContextModifier>,
    role: Option<&Ident>,
) -> PgWireResult<Response> {
    if matches!(
        modifier,
        Some(ContextModifier::Local) | Some(ContextModifier::Global)
    ) {
        return Err(feature_not_supported(
            "SET LOCAL ROLE and SET GLOBAL ROLE are not supported; use SET ROLE"
                .to_string(),
        ));
    }
    if client.transaction_status() != pgwire::messages::response::TransactionStatus::Idle
    {
        return Err(feature_not_supported(
            "SET ROLE is not supported inside a transaction block".to_string(),
        ));
    }
    let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
        return Err(session_not_initialized());
    };
    let Some(acl) = crate::acl::pg_acl(context) else {
        return Err(feature_not_supported(
            "SET ROLE requires --rbac".to_string(),
        ));
    };
    let policy = crate::policy_rules::policy_session(context)
        .ok_or_else(|| feature_not_supported("SET ROLE requires --rbac".to_string()))?;
    policy
        .reload_roles(acl.client.as_ref())
        .await
        .map_err(|error| {
            user_error("XX000", format!("reading role membership: {error}"))
        })?;
    let session_user = session.session.identity.user.clone();
    let target = match role {
        None => session_user.clone(),
        Some(role) => {
            let name = crate::ddl::normalize_ident(role)?;
            if name.eq_ignore_ascii_case("none") {
                session_user.clone()
            } else {
                name
            }
        }
    };
    if target != session_user {
        let roles = policy.roles();
        if roles.role_by_name(&target).is_none() {
            return Err(user_error(
                "42704",
                format!("role \"{target}\" does not exist"),
            ));
        }
        let superuser = roles
            .role_by_name(&session_user)
            .is_some_and(|role| role.superuser);
        let member = roles
            .effective_role_names(&session_user)
            .iter()
            .any(|role| role == &target);
        if !superuser && !member {
            return Err(user_error(
                crate::acl::INSUFFICIENT_PRIVILEGE,
                format!("permission denied to set role \"{target}\""),
            ));
        }
    }
    let entry = acl
        .switch_user(&target)
        .await
        .map_err(|error| user_error("XX000", format!("loading role ACL: {error}")))?;
    acl.set_entry(Arc::clone(&entry));
    session.session.set_acl(Arc::clone(&entry));
    policy.set_acl(Arc::clone(&entry));
    if let Some(effective) = context
        .state()
        .config()
        .options()
        .extensions
        .get::<crate::session::PgEffectiveUser>()
    {
        effective.set((target != session_user).then(|| target.clone()));
    }
    session
        .session
        .replace_visible_databases(entry.view().visible_namespaces());
    session.session.reload_views_now().await;
    session.settings.bump();
    Ok(Response::Execution(Tag::new("SET")))
}

impl QueryHook for SessionSettingsHook {
    fn handle_simple_query<'a>(
        &'a self,
        statement: &'a Statement,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            // Every `SET`/`RESET`/`DISCARD`, whichever hook ends up serving it,
            // may change a setting a prepared plan embeds: bump before dispatch so
            // the next `Execute` of an older plan replans.
            if matches!(
                statement,
                Statement::Set(_) | Statement::Reset(_) | Statement::Discard { .. }
            ) {
                match settings_generation(client) {
                    Ok(settings) => settings.bump(),
                    Err(error) => return Some(Err(error)),
                }
            }
            match statement {
                Statement::Set(set) => {
                    Self::handle_set(set, session_context, client).await
                }
                Statement::ShowVariable { variable } => {
                    Self::handle_show(variable, client)
                }
                Statement::Reset(reset) => {
                    Some(Self::handle_reset(reset, session_context, client).await)
                }
                Statement::Discard { object_type } => {
                    Some(Self::handle_discard(object_type, session_context, client).await)
                }
                Statement::Deallocate { name, .. } => {
                    Some(Self::handle_deallocate(name, client))
                }
                _ => None,
            }
        })
    }

    fn handle_extended_parse_query<'a>(
        &'a self,
        statement: &'a Statement,
        _session_context: &'a SessionContext,
        _client: &'a (dyn ClientInfo + Send + Sync),
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<LogicalPlan>>> {
        Box::pin(async move {
            match statement {
                // The upstream `SetShowHook` plans every `SET` as a placeholder;
                // the assignment is applied in `handle_extended_query`.
                Statement::Set(_) => None,
                Statement::Reset(_) => Some(Ok(Self::placeholder_plan())),
                Statement::Deallocate { name, .. } => {
                    if !is_deallocate_all(name)
                        && let Err(error) = deallocate_target(name)
                    {
                        return Some(Err(error));
                    }
                    Some(Ok(Self::placeholder_plan()))
                }
                // `Describe` reads the plan the statement was parsed into, so a
                // `SHOW` this hook answers must be claimed here as well: the
                // upstream placeholder would describe a generic `show`/`TEXT`
                // column while `Execute` returns the parameter's own name.
                Statement::ShowVariable { variable } => Self::show_plan(variable),
                Statement::Discard { object_type } => match object_type {
                    DiscardObject::ALL => Some(Ok(Self::placeholder_plan())),
                    other => Some(Err(feature_not_supported(format!(
                        "DISCARD {other} is not supported: this server implements \
                         DISCARD ALL only"
                    )))),
                },
                _ => None,
            }
        })
    }

    fn handle_extended_query<'a>(
        &'a self,
        statement: &'a Statement,
        _logical_plan: &'a LogicalPlan,
        _params: &'a ParamValues,
        session_context: &'a SessionContext,
        client: &'a mut dyn HookClient,
    ) -> futures::future::BoxFuture<'a, Option<PgWireResult<Response>>> {
        Box::pin(async move {
            self.handle_simple_query(statement, session_context, client)
                .await
        })
    }
}

/// `DEALLOCATE ALL`, which `DISCARD ALL` also includes: drops every named
/// prepared statement from pgwire's store and the connection's per-statement
/// tracking, leaving the unnamed statement and open portals alone.
fn deallocate_all(client: &mut dyn HookClient) {
    let Some(session) = client.session_extensions().get::<ConnectionSession>() else {
        return;
    };
    for name in session.settings.forget_named() {
        client.portal_store().rm_statement(&name);
    }
    for name in session.cancellation.forget_named_statements() {
        client.portal_store().rm_statement(&name);
    }
}

/// True when `name` is the unquoted `ALL` keyword of `DEALLOCATE ALL`.
/// A quoted `"ALL"` targets a prepared statement named `ALL` instead.
fn is_deallocate_all(name: &Ident) -> bool {
    name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all")
}

/// Normalizes a prepared statement identifier as PostgreSQL does: unquoted
/// names fold ASCII letters to lower case while quoted names keep exact case.
fn deallocate_target(name: &Ident) -> PgWireResult<String> {
    if name.quote_style.is_some() {
        if name.value.is_empty() {
            return Err(user_error(
                "42601",
                "zero-length delimited identifier at or near \"\"\"\"".to_string(),
            ));
        }
        Ok(name.value.clone())
    } else {
        Ok(name.value.to_ascii_lowercase())
    }
}

/// True for exactly `timezone`; `datafusion.execution.time_zone` and other
/// dotted names stay with their own handlers.
fn is_timezone_variable(variable: &ObjectName) -> bool {
    variable.0.len() == 1
        && variable.0[0]
            .as_ident()
            .is_some_and(|ident| ident.value.eq_ignore_ascii_case("timezone"))
}

/// The `RESET` names of the time zone: `timezone`, `time.zone` (the
/// rewritten `RESET TIME ZONE`) and DataFusion's canonical key.
fn is_time_zone_parameter(name: &str) -> bool {
    matches!(
        name,
        "timezone" | "time.zone" | "datafusion.execution.time_zone"
    )
}

/// Resolve one `SET TIME ZONE` value expression.
enum ZoneValue {
    Name(String),
    Default,
    Unsupported(String),
}

fn zone_value(expr: &Expr) -> ZoneValue {
    match expr {
        Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("default") => {
            ZoneValue::Default
        }
        Expr::Identifier(ident) => ZoneValue::Name(ident.value.clone()),
        Expr::Value(literal) => match literal.clone().into_string() {
            Some(value) => ZoneValue::Name(value),
            None => ZoneValue::Unsupported(expr.to_string()),
        },
        other => ZoneValue::Unsupported(other.to_string()),
    }
}

/// Validate an IANA time zone name and return its canonical spelling.
fn canonical_time_zone(raw: &str) -> Option<String> {
    TimeZone::get(raw.trim())
        .ok()?
        .iana_name()
        .map(str::to_string)
}

/// Apply one `SET TIME ZONE` value to this connection.
async fn assign_time_zone(
    value: &Expr,
    context: &SessionContext,
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    match zone_value(value) {
        ZoneValue::Default => {
            let defaults = session_defaults(client)?;
            let zone = defaults.config.options().execution.time_zone.clone();
            write_config(context, move |current| {
                current.options_mut().execution.time_zone = zone;
                Ok(())
            })?;
            defaults.restore_metadata_key(client.metadata_mut(), TIMEZONE_METADATA_KEY);
            reset_session_parameter(client, "TimeZone");
            Ok(Response::Execution(Tag::new("SET")))
        }
        ZoneValue::Name(raw) => {
            let Some(zone) = canonical_time_zone(&raw) else {
                return Err(invalid_time_zone_value(&raw, None));
            };
            write_config(context, {
                let zone = zone.clone();
                move |current| {
                    current.options_mut().execution.time_zone = Some(zone.parse()?);
                    Ok(())
                }
            })?;
            client
                .metadata_mut()
                .insert(TIMEZONE_METADATA_KEY.to_string(), zone.clone());
            set_session_parameter(client, "TimeZone", &zone);
            Ok(Response::Execution(Tag::new("SET")))
        }
        ZoneValue::Unsupported(raw) => Err(invalid_time_zone_value(
            &raw,
            Some("only IANA time zone names are supported"),
        )),
    }
}

/// `SET LOCAL TIME ZONE ...` / `SET LOCAL timezone = ...`.
///
/// Inside a block the override is applied like `SET`, after the block noted
/// the session value it hides; the block's end restores that value. Outside a
/// block PostgreSQL validates the value, warns and changes nothing.
async fn assign_local_time_zone(
    value: &Expr,
    context: &SessionContext,
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    match zone_value(value) {
        ZoneValue::Default => {}
        ZoneValue::Name(raw) => {
            if canonical_time_zone(&raw).is_none() {
                return Err(invalid_time_zone_value(&raw, None));
            }
        }
        ZoneValue::Unsupported(raw) => {
            return Err(invalid_time_zone_value(
                &raw,
                Some("only IANA time zone names are supported"),
            ));
        }
    }
    if !note_local_assignment(client, SettingKey::TimeZone) {
        warn_set_local_outside_block(client).await?;
        return Ok(Response::Execution(Tag::new("SET")));
    }
    assign_time_zone(value, context, client).await
}

/// `SET lakesoul.read.time_travel = '<RFC3339>' | DEFAULT`.
async fn assign_time_travel(
    scope: &Option<ContextModifier>,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if matches!(scope, Some(ContextModifier::Global)) {
        return Err(feature_not_supported(
            "SET GLOBAL is not supported: use SET or SET SESSION".to_string(),
        ));
    }
    if values.len() != 1 {
        return Err(invalid_time_travel_value(
            &values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            Some("expected a single RFC3339 timestamp"),
        ));
    }
    let value = match &values[0] {
        Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("default") => None,
        Expr::Value(literal) => {
            let Some(raw) = literal.clone().into_string() else {
                return Err(invalid_time_travel_value(
                    &expr_text(&values[0]),
                    Some("expected an RFC3339 string literal or DEFAULT"),
                ));
            };
            canonical_time_travel(&raw)
                .map_err(|detail| invalid_time_travel_value(&raw, Some(&detail)))?
        }
        other => {
            return Err(invalid_time_travel_value(
                &expr_text(other),
                Some("expected an RFC3339 string literal or DEFAULT"),
            ));
        }
    };
    let key = SettingKey::Parameter(TIME_TRAVEL_PARAMETER.to_string());
    match scope {
        Some(ContextModifier::Local) => {
            if !note_local_assignment(client, key) {
                warn_set_local_outside_block(client).await?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
        }
        _ => note_session_assignment(client, key),
    }
    let session = client
        .session_extensions()
        .get::<ConnectionSession>()
        .ok_or_else(session_not_initialized)?;
    match value {
        Some(value) => {
            session
                .session
                .parameters
                .set(TIME_TRAVEL_PARAMETER, &value);
        }
        None => {
            session.session.parameters.reset(TIME_TRAVEL_PARAMETER);
        }
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// The textual value of a `SET` right-hand side for the simple generic
/// settings handled locally by this hook.
fn assignment_value_text(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::Value(value) => value
            .clone()
            .into_string()
            .or_else(|| Some(value.to_string())),
        Expr::UnaryOp { .. } => Some(expr.to_string()),
        _ => None,
    }
}

/// `DEFAULT` the keyword; the string `'default'` is an ordinary value.
fn is_default_value(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Identifier(ident)
            if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default")
    )
}

fn single_set_value(values: &[Expr], name: &str) -> PgWireResult<Option<String>> {
    if values.len() != 1 {
        return Err(invalid_generic_setting_value(
            name,
            &values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        ));
    }
    if is_default_value(&values[0]) {
        return Ok(None);
    }
    assignment_value_text(&values[0])
        .map(Some)
        .ok_or_else(|| invalid_generic_setting_value(name, &values[0].to_string()))
}

fn invalid_generic_setting_value(name: &str, value: &str) -> PgWireError {
    user_error(
        INVALID_PARAMETER_VALUE,
        crate::setting_values::invalid_value_message(name, value),
    )
}

/// The value a `SET` assigns to a PostgreSQL parameter, validated and in the
/// form `SHOW` displays; `None` for `DEFAULT`.
fn validated_set_value(
    name: &str,
    values: &[Expr],
    client: &dyn HookClient,
) -> PgWireResult<Option<String>> {
    let raw = if name == "datestyle" {
        // The only list-valued parameter here: `SET datestyle = ISO, MDY`.
        // Its value may also be the word `default`, which means `DEFAULT`.
        let items = values
            .iter()
            .map(|value| {
                assignment_value_text(value).ok_or_else(|| {
                    invalid_generic_setting_value(name, &value.to_string())
                })
            })
            .collect::<PgWireResult<Vec<_>>>()?;
        Some(items.join(", ")).filter(|raw| !raw.eq_ignore_ascii_case("default"))
    } else {
        single_set_value(values, name)?
    };
    let Some(raw) = raw else {
        return Ok(None);
    };
    let session = client
        .session_extensions()
        .get::<ConnectionSession>()
        .ok_or_else(session_not_initialized)?;
    let current = PgParameters::canonical(name)
        .map(|name| session.session.parameters.display_value(client, name))
        .unwrap_or_default();
    crate::setting_values::canonical_value(name, &raw, &current)
        .map(Some)
        .map_err(|error| error.into_pg_error(name, &raw))
}

/// `SET LOCAL datafusion.*` / extension config key. The key must exist in the
/// connection's config entries; runtime options are refused because the
/// runtime environment is not part of the transaction snapshot.
async fn assign_local_config(
    key: &str,
    values: &[Expr],
    context: &SessionContext,
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if key.starts_with("datafusion.runtime.") {
        return Err(feature_not_supported(format!(
            "SET LOCAL {key} is not supported: runtime options are not part of \
             the connection's transactional session settings"
        )));
    }
    let value = single_set_value(values, key)?;
    if config_entry(context.state().config().options(), key).is_none() {
        return Err(unrecognized_parameter(key));
    }
    // Validate against a clone so an invalid value is rejected before it can
    // change a setting or an aborted statement leaves a hidden local value.
    if let Some(value) = &value {
        let mut probe = context.state().config().clone();
        if let Err(error) = probe.options_mut().set(key, value) {
            return Err(invalid_generic_setting_value(key, &error.to_string()));
        }
    }
    if !note_local_assignment(client, SettingKey::Config(key.to_string())) {
        warn_set_local_outside_block(client).await?;
        return Ok(Response::Execution(Tag::new("SET")));
    }
    match value {
        Some(value) => {
            write_config(context, |config| config.options_mut().set(key, &value))?;
        }
        None => session_defaults(client)?.restore_config_key(key, context)?,
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// `SET [SESSION]` or `SET LOCAL` of one of the metadata-backed PostgreSQL
/// settings.
async fn assign_metadata(
    name: &str,
    values: &[Expr],
    local: bool,
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    let value = validated_set_value(name, values, client)?;
    let key = SettingKey::Metadata(name.to_string());
    if !local {
        note_session_assignment(client, key);
    } else if !note_local_assignment(client, key) {
        warn_set_local_outside_block(client).await?;
        return Ok(Response::Execution(Tag::new("SET")));
    }
    let value = match value {
        Some(value) => Some(value),
        None => session_defaults(client)?.metadata_default(name).flatten(),
    };
    match &value {
        Some(value) => set_session_parameter(client, name, value),
        None => reset_session_parameter(client, name),
    }
    restore_metadata_key(client.metadata_mut(), name, value.as_deref());
    Ok(Response::Execution(Tag::new("SET")))
}

/// `SET [SESSION] statement_timeout`.
fn assign_statement_timeout(
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    let raw = single_set_value(values, "statement_timeout")?;
    let millis = match raw.as_deref() {
        Some(raw) => Some(
            crate::transaction::parse_timeout_millis(raw)
                .ok_or_else(|| invalid_generic_setting_value("statement_timeout", raw))?,
        ),
        None => None,
    };
    note_session_assignment(client, SettingKey::StatementTimeout);
    let value = match millis {
        Some(0) => None,
        Some(millis) => Some(millis.to_string()),
        None => session_defaults(client)?
            .metadata_default(STATEMENT_TIMEOUT_KEY)
            .flatten(),
    };
    match value {
        Some(value) => {
            client
                .metadata_mut()
                .insert(STATEMENT_TIMEOUT_KEY.to_string(), value);
        }
        None => {
            client.metadata_mut().remove(STATEMENT_TIMEOUT_KEY);
        }
    }
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        session.session.parameters.reset("statement_timeout");
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// `SET LOCAL statement_timeout`.
async fn assign_local_statement_timeout(
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    let raw = single_set_value(values, "statement_timeout")?;
    let millis = match raw.as_deref() {
        Some(raw) => Some(
            crate::transaction::parse_timeout_millis(raw)
                .ok_or_else(|| invalid_generic_setting_value("statement_timeout", raw))?,
        ),
        None => None,
    };
    if !note_local_assignment(client, SettingKey::StatementTimeout) {
        warn_set_local_outside_block(client).await?;
        return Ok(Response::Execution(Tag::new("SET")));
    }
    let value = match millis {
        Some(0) => None,
        Some(millis) => Some(millis.to_string()),
        None => session_defaults(client)?
            .metadata_default(STATEMENT_TIMEOUT_KEY)
            .flatten(),
    };
    match value {
        Some(value) => {
            client
                .metadata_mut()
                .insert(STATEMENT_TIMEOUT_KEY.to_string(), value);
        }
        None => {
            client.metadata_mut().remove(STATEMENT_TIMEOUT_KEY);
        }
    }
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        session.session.parameters.reset("statement_timeout");
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// `SET LOCAL` of a generic `PgParameters` setting not covered by a dedicated
/// hook.
async fn assign_local_parameter(
    name: &str,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    let value = validated_set_value(name, values, client)?;
    if !note_local_assignment(client, SettingKey::Parameter(name.to_string())) {
        warn_set_local_outside_block(client).await?;
        return Ok(Response::Execution(Tag::new("SET")));
    }
    let session = client
        .session_extensions()
        .get::<ConnectionSession>()
        .ok_or_else(session_not_initialized)?;
    match &value {
        Some(value) => {
            session.session.parameters.set(name, value);
        }
        None => {
            session.session.parameters.reset(name);
        }
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// Validate an RFC3339 timestamp and normalize it to UTC with milliseconds.
///
/// Empty means "off". The error is the human-readable detail; callers wrap it
/// in their own parameter-name message.
pub(crate) fn canonical_time_travel(raw: &str) -> Result<Option<String>, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let parsed = DateTime::parse_from_rfc3339(raw).map_err(|error| {
        format!(
            "not an RFC3339 timestamp with an explicit offset (e.g. \
             2026-11-20T10:00:00+08:00): {error}"
        )
    })?;
    Ok(Some(
        parsed
            .with_timezone(&Utc)
            .to_rfc3339_opts(SecondsFormat::Millis, true),
    ))
}

fn expr_text(expr: &Expr) -> String {
    expr.to_string()
}

/// Apply `SET row_security = on|off`.
///
/// The value is stored both in the PostgreSQL parameter map (`SHOW`) and in
/// the connection's [`PolicySession`], which the planner rules read.
async fn assign_row_security(
    scope: Option<ContextModifier>,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if matches!(scope, Some(ContextModifier::Global)) {
        return Err(feature_not_supported(
            "SET GLOBAL is not supported: use SET or SET SESSION".to_string(),
        ));
    }
    if values.len() != 1 {
        return Err(invalid_row_security_value(
            &values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        ));
    }
    let raw = values[0].to_string();
    let raw = raw.trim_matches('\'');
    let enabled =
        parse_row_security(raw).ok_or_else(|| invalid_row_security_value(raw))?;
    match scope {
        Some(ContextModifier::Local) => {
            if !note_local_assignment(client, SettingKey::RowSecurity) {
                warn_set_local_outside_block(client).await?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
        }
        _ => note_session_assignment(client, SettingKey::RowSecurity),
    }
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        session
            .session
            .parameters
            .set("row_security", if enabled { "on" } else { "off" });
        if let Some(policy) = session.session.policy() {
            policy.set_row_security(enabled);
        }
    }
    Ok(Response::Execution(Tag::new("SET")))
}

pub(crate) fn parse_row_security(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" | "default" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

fn reset_row_security(client: &dyn HookClient) {
    if let Some(session) = client.session_extensions().get::<ConnectionSession>()
        && let Some(policy) = session.session.policy()
    {
        policy.set_row_security(true);
    }
}

fn invalid_row_security_value(value: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        INVALID_PARAMETER_VALUE.to_string(),
        format!("invalid value for parameter \"row_security\": \"{value}\""),
    )))
}

/// `SET idle_in_transaction_session_timeout = ...`.
///
/// The value is stored in PostgreSQL's display form (`5s`, `100ms`, `0` to
/// disable) in `PgParameters`, the same map `set_config` writes: `SHOW` and
/// the statement-boundary check in [`crate::transaction::expire_idle_block`]
/// then read the same spelling. `SET ... TO DEFAULT` returns to the startup
/// value.
async fn assign_idle_timeout(
    scope: &Option<ContextModifier>,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if matches!(scope, Some(ContextModifier::Global)) {
        return Err(feature_not_supported(
            "SET GLOBAL is not supported: use SET or SET SESSION".to_string(),
        ));
    }
    if values.len() != 1 {
        return Err(invalid_idle_timeout_value(
            &values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        ));
    }
    let raw = match &values[0] {
        Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("default") => None,
        Expr::Value(literal) => Some(
            literal
                .clone()
                .into_string()
                .unwrap_or_else(|| expr_text(&values[0])),
        ),
        other => Some(expr_text(other)),
    };
    let millis = match raw.as_deref().map(str::trim) {
        None => None,
        Some(raw) => Some(
            crate::transaction::parse_timeout_millis(raw)
                .ok_or_else(|| invalid_idle_timeout_value(raw))?,
        ),
    };
    let key =
        SettingKey::Parameter(crate::transaction::IDLE_TIMEOUT_PARAMETER.to_string());
    match scope {
        Some(ContextModifier::Local) => {
            if !note_local_assignment(client, key) {
                warn_set_local_outside_block(client).await?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
        }
        _ => note_session_assignment(client, key),
    }
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        let parameters = &session.session.parameters;
        match millis {
            // `DEFAULT` goes back to the connection's startup value.
            None => {
                parameters.reset(crate::transaction::IDLE_TIMEOUT_PARAMETER);
            }
            // An explicit value, `0` included, overrides the startup value.
            Some(millis) => {
                parameters.set(
                    crate::transaction::IDLE_TIMEOUT_PARAMETER,
                    &crate::transaction::format_timeout_millis(millis),
                );
            }
        }
    }
    Ok(Response::Execution(Tag::new("SET")))
}

/// The GUC a `BEGIN` without an access mode reads.
const DEFAULT_READ_ONLY_PARAMETER: &str = "default_transaction_read_only";

/// `SET default_transaction_read_only = on|off|DEFAULT`.
///
/// Stored in the connection metadata, where `SET SESSION CHARACTERISTICS AS
/// TRANSACTION READ ONLY` also stores it and `RESET` clears it; the next
/// `BEGIN` without an access mode reads it from there. `DEFAULT` clears it
/// too, so blocks are read-write again. Like other settings it follows the
/// block: `ROLLBACK` undoes it and `SET LOCAL` lasts until the block ends.
async fn assign_default_read_only(
    scope: &Option<ContextModifier>,
    values: &[Expr],
    client: &mut dyn HookClient,
) -> PgWireResult<Response> {
    if matches!(scope, Some(ContextModifier::Global)) {
        return Err(feature_not_supported(
            "SET GLOBAL is not supported: use SET or SET SESSION".to_string(),
        ));
    }
    let raw = match values {
        [Expr::Identifier(ident)] if ident.value.eq_ignore_ascii_case("default") => None,
        [Expr::Value(literal)] => Some(
            literal
                .clone()
                .into_string()
                .unwrap_or_else(|| expr_text(&values[0])),
        ),
        [other] => Some(expr_text(other)),
        _ => Some(
            values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        ),
    };
    let value = match raw {
        None => None,
        Some(raw) => {
            let read_only = crate::transaction::parse_bool_setting(&raw).ok_or_else(|| {
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_string(),
                    INVALID_PARAMETER_VALUE.to_string(),
                    format!(
                        "parameter \"{DEFAULT_READ_ONLY_PARAMETER}\" requires a Boolean value"
                    ),
                )))
            })?;
            Some(if read_only { "on" } else { "off" })
        }
    };
    let key = SettingKey::Metadata(DEFAULT_READ_ONLY_PARAMETER.to_string());
    match scope {
        Some(ContextModifier::Local) => {
            if !note_local_assignment(client, key) {
                warn_set_local_outside_block(client).await?;
                return Ok(Response::Execution(Tag::new("SET")));
            }
        }
        _ => note_session_assignment(client, key),
    }
    // An earlier `set_config` override would hide the new value.
    reset_session_parameter(client, DEFAULT_READ_ONLY_PARAMETER);
    restore_metadata_key(client.metadata_mut(), DEFAULT_READ_ONLY_PARAMETER, value);
    Ok(Response::Execution(Tag::new("SET")))
}

fn invalid_idle_timeout_value(value: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        INVALID_PARAMETER_VALUE.to_string(),
        format!(
            "invalid value for parameter \"idle_in_transaction_session_timeout\": \"{value}\""
        ),
    )))
}

fn invalid_time_travel_value(value: &str, detail: Option<&str>) -> PgWireError {
    let message = match detail {
        Some(detail) => format!(
            "invalid value for parameter \"{TIME_TRAVEL_PARAMETER}\": \
             \"{value}\" ({detail})"
        ),
        None => format!(
            "invalid value for parameter \"{TIME_TRAVEL_PARAMETER}\": \"{value}\""
        ),
    };
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        INVALID_PARAMETER_VALUE.to_string(),
        message,
    )))
}

/// Record a value in the connection's session parameters.
fn set_session_parameter(client: &dyn HookClient, name: &str, value: &str) {
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        session.session.parameters.set(name, value);
    }
}

pub(crate) fn reset_session_parameter(client: &dyn HookClient, name: &str) {
    if let Some(session) = client.session_extensions().get::<ConnectionSession>() {
        session.session.parameters.reset(name);
    }
}

fn session_defaults(client: &dyn HookClient) -> PgWireResult<SessionDefaults> {
    client
        .session_extensions()
        .get::<ConnectionSession>()
        .map(|session| session.defaults.clone())
        .ok_or_else(session_not_initialized)
}

/// The connection's setting generation, shared with its statement executor.
pub(crate) fn settings_generation(
    client: &dyn HookClient,
) -> PgWireResult<Arc<SettingsGeneration>> {
    client
        .session_extensions()
        .get::<ConnectionSession>()
        .map(|session| Arc::clone(&session.settings))
        .ok_or_else(session_not_initialized)
}

/// Lowercase a parameter name, keeping its dotted namespaces.
pub(crate) fn normalized_parameter(variable: &ObjectName) -> String {
    variable
        .0
        .iter()
        .filter_map(|part| part.as_ident())
        .map(|ident| ident.value.to_lowercase())
        .collect::<Vec<_>>()
        .join(".")
}

/// A one-column text plan, the shape `SHOW <parameter>` describes.
///
/// A hook that answers `SHOW` in `Execute` must return this from its parse
/// hook: `Describe` reports the schema of the parsed plan, and the upstream
/// placeholder would describe a generic `show`/`TEXT` column instead of the
/// column and type the response carries.
impl SessionSettingsHook {
    /// The plan `Describe` reports for a `SHOW` this hook answers.
    fn show_plan(variable: &[Ident]) -> Option<PgWireResult<LogicalPlan>> {
        if variable.len() == 1 && variable[0].value.eq_ignore_ascii_case("all") {
            return Some(columns_plan(&["name", "setting", "description"]));
        }
        show_name(variable).map(text_column_plan)
    }
}

/// `SHOW ALL`: one row per session parameter.
fn show_all_response(
    parameters: &PgParameters,
    search_path: &[String],
    client: &(impl ClientInfo + ?Sized),
) -> PgWireResult<Response> {
    let fields = vec![
        FieldInfo::new(
            "name".to_string(),
            None,
            None,
            Type::TEXT,
            FieldFormat::Text,
        ),
        FieldInfo::new(
            "setting".to_string(),
            None,
            None,
            Type::TEXT,
            FieldFormat::Text,
        ),
        FieldInfo::new(
            "description".to_string(),
            None,
            None,
            Type::TEXT,
            FieldFormat::Text,
        ),
    ];
    let mut rows = Vec::new();
    for (name, _) in parameters.entries() {
        let value = if name.eq_ignore_ascii_case("search_path") {
            crate::search_path::format_search_path(search_path)
        } else {
            parameters.display_value(client, name)
        };
        let mut encoder = DataRowEncoder::new(Arc::new(fields.clone()));
        encoder.encode_field(&Some(name))?;
        encoder.encode_field(&Some(value.as_str()))?;
        encoder.encode_field(&Some(description(name)))?;
        rows.push(Ok(encoder.take_row()));
    }
    let stream = futures::stream::iter(rows);
    Ok(Response::Query(QueryResponse::new(
        Arc::new(fields),
        Box::pin(stream),
    )))
}

/// A text-only plan with several named columns, the shape `SHOW ALL`
/// describes.
fn columns_plan(names: &[&str]) -> PgWireResult<LogicalPlan> {
    let schema = Schema::new(
        names
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    );
    let schema = schema
        .to_dfschema()
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    Ok(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(schema),
    }))
}

pub(crate) fn text_column_plan(name: &str) -> PgWireResult<LogicalPlan> {
    let schema = Schema::new(vec![Field::new(name, DataType::Utf8, false)]);
    let schema = schema
        .to_dfschema()
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    Ok(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(schema),
    }))
}

/// A one-cell text response, the shape `SHOW` uses.
///
/// PostgreSQL reports `SHOW` results as `text` (OID 25), the same type the
/// parsed plan's `Utf8` column describes as, so `Describe` and `Execute`
/// agree and both match the reference server.
pub(crate) fn show_response(name: &str, value: &str) -> PgWireResult<Response> {
    let fields = vec![FieldInfo::new(
        name.to_string(),
        None,
        None,
        Type::TEXT,
        FieldFormat::Text,
    )];
    let mut encoder = DataRowEncoder::new(Arc::new(fields.clone()));
    encoder.encode_field(&Some(value))?;
    let row: PgWireResult<DataRow> = Ok(encoder.take_row());
    let stream = futures::stream::once(async move { row });
    Ok(Response::Query(QueryResponse::new(
        Arc::new(fields),
        Box::pin(stream),
    )))
}

fn invalid_time_zone_value(value: &str, detail: Option<&str>) -> PgWireError {
    let message = match detail {
        Some(detail) => {
            format!("invalid value for parameter \"TimeZone\": \"{value}\" ({detail})")
        }
        None => format!("invalid value for parameter \"TimeZone\": \"{value}\""),
    };
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        INVALID_PARAMETER_VALUE.to_string(),
        message,
    )))
}

fn unrecognized_parameter(name: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        UNDEFINED_OBJECT.to_string(),
        format!("unrecognized configuration parameter \"{name}\""),
    )))
}

fn feature_not_supported(message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        FEATURE_NOT_SUPPORTED.to_string(),
        message,
    )))
}

/// Rewrite a single-statement `RESET TIME ZONE` into `RESET timezone`.
///
/// sqlparser's `RESET` parser reads one object name, so the PostgreSQL
/// multi-word spelling fails to parse. The rewrite is deliberately exact: the
/// whole input must be that statement (trailing whitespace and one `;`
/// allowed), so a batch containing it is left untouched rather than risking a
/// rewrite inside a string literal or comment.
pub(crate) fn rewrite_reset_time_zone(sql: &str) -> Option<String> {
    let body = sql.trim().trim_end_matches(';').trim_end();
    let mut words = body.split_whitespace();
    let is_reset = words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("reset"))
        && words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("time"))
        && words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("zone"))
        && words.next().is_none();
    is_reset.then(|| "RESET timezone".to_string())
}

/// Rewrite `SET SCHEMA <value>` into `SET search_path = <value>`.
///
/// sqlparser's `SET` parser expects `name = value` or `name TO value` and
/// rejects PostgreSQL's `SET SCHEMA 'name'` form. The rewrite is exact: the
/// whole input must be that one statement.
pub(crate) fn rewrite_set_schema(sql: &str) -> Option<String> {
    let body = sql.trim().trim_end_matches(';').trim_end();
    if !body
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("set"))
    {
        return None;
    }
    let rest = body[3..].trim_start();
    if !rest
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("schema"))
    {
        return None;
    }
    let value = rest[6..].trim_start();
    if value.is_empty() || value.contains(';') {
        return None;
    }
    Some(format!("SET search_path = {value}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::config::ConfigNonZeroUsize;
    use datafusion::sql::sqlparser::ast::Value;

    fn sql_state(error: &PgWireError) -> Option<&str> {
        match error {
            PgWireError::UserError(info) => Some(info.code.as_str()),
            _ => None,
        }
    }

    #[test]
    fn set_schema_rewrite_is_exact() {
        assert_eq!(
            rewrite_set_schema("SET SCHEMA 'public'").as_deref(),
            Some("SET search_path = 'public'")
        );
        assert_eq!(
            rewrite_set_schema("  set schema \"marts\" ; ").as_deref(),
            Some("SET search_path = \"marts\"")
        );
        assert_eq!(
            rewrite_set_schema("SET SCHEMA DEFAULT"),
            Some("SET search_path = DEFAULT".into())
        );
        assert_eq!(rewrite_set_schema("SET SCHEMA 'a'; SELECT 1"), None);
        assert_eq!(rewrite_set_schema("SELECT 'SET SCHEMA'"), None);
        assert_eq!(rewrite_set_schema("SET search_path = 'public'"), None);
    }

    #[test]
    fn reset_time_zone_rewrite_is_exact() {
        assert_eq!(
            rewrite_reset_time_zone("RESET TIME ZONE").as_deref(),
            Some("RESET timezone")
        );
        assert_eq!(
            rewrite_reset_time_zone("  reset  time  zone ;  ").as_deref(),
            Some("RESET timezone")
        );
        // A batch is left for the parser: rewriting one statement inside it
        // could hit a string literal or comment.
        assert_eq!(rewrite_reset_time_zone("RESET TIME ZONE; SELECT 1"), None);
        assert_eq!(rewrite_reset_time_zone("RESET TIME ZONE SCHEMA"), None);
        assert_eq!(rewrite_reset_time_zone("SELECT 'RESET TIME ZONE'"), None);
        assert_eq!(rewrite_reset_time_zone("RESET timezone"), None);
    }

    #[test]
    fn writes_through_the_session_state() {
        // Regression guard for the upstream bug: a write through
        // `SessionContext::state()` (an owned clone) would be discarded and
        // this assertion would observe the default `None`.
        let context = SessionContext::new();
        set_time_zone(&context, Some("America/New_York"));
        assert_eq!(
            context
                .state()
                .config()
                .options()
                .execution
                .time_zone
                .as_ref()
                .map(|time_zone| time_zone.as_str()),
            Some("America/New_York")
        );
    }

    #[test]
    fn time_zone_values_resolve_or_are_rejected() {
        assert_eq!(
            canonical_time_zone(" America/New_York ").as_deref(),
            Some("America/New_York")
        );
        assert_eq!(canonical_time_zone("UTC").as_deref(), Some("UTC"));
        assert_eq!(canonical_time_zone("Not/AZone"), None);
        assert_eq!(canonical_time_zone(""), None);
    }

    #[test]
    fn set_values_are_classified() {
        let numeric: Expr = Expr::Value(Value::Number("5".to_string(), false).into());
        assert!(matches!(zone_value(&numeric), ZoneValue::Unsupported(_)));
        let default =
            Expr::Identifier(datafusion::sql::sqlparser::ast::Ident::new("DEFAULT"));
        assert!(matches!(zone_value(&default), ZoneValue::Default));
        let name: Expr =
            Expr::Value(Value::SingleQuotedString("America/New_York".to_string()).into());
        let ZoneValue::Name(name) = zone_value(&name) else {
            panic!("a string literal is a time zone name");
        };
        assert_eq!(name, "America/New_York");
    }

    fn set_time_zone(context: &SessionContext, zone: Option<&str>) {
        let zone = zone.map(|zone| zone.parse().expect("valid time zone"));
        write_config(context, move |config| {
            config.options_mut().execution.time_zone = zone;
            Ok(())
        })
        .expect("write the time zone");
    }

    fn startup_defaults() -> (SessionContext, SessionDefaults, HashMap<String, String>) {
        let context = SessionContext::new();
        let mut metadata = HashMap::new();
        metadata.insert(
            TIMEZONE_METADATA_KEY.to_string(),
            DEFAULT_TIME_ZONE.to_string(),
        );
        metadata.insert(STATEMENT_TIMEOUT_KEY.to_string(), "60000".to_string());
        metadata.insert(
            SEARCH_PATH_METADATA_KEY.to_string(),
            "public, pg_catalog".to_string(),
        );
        let defaults = SessionDefaults::capture(
            &context,
            &metadata,
            crate::search_path::default_search_path(),
        );
        (context, defaults, metadata)
    }

    #[test]
    fn reset_all_restores_config_and_metadata() {
        let (context, defaults, mut metadata) = startup_defaults();
        let startup_batch_size = context.state().config().options().execution.batch_size;
        let startup_time_zone = context
            .state()
            .config()
            .options()
            .execution
            .time_zone
            .clone();
        write_config(&context, |config| {
            config.options_mut().execution.time_zone =
                Some("Asia/Tokyo".parse().unwrap());
            config.options_mut().execution.batch_size =
                ConfigNonZeroUsize::try_new(7).expect("a non-zero batch size");
            Ok(())
        })
        .expect("mutate the session config");
        metadata.insert("timezone".to_string(), "Asia/Tokyo".to_string());
        metadata.insert("statement_timeout_ms".to_string(), "1".to_string());
        metadata.insert("search_path".to_string(), "private".to_string());

        defaults
            .restore_all(
                &context,
                &Arc::new(parking_lot::RwLock::new(
                    crate::session::SessionSettings::default(),
                )),
                &mut metadata,
            )
            .unwrap();

        let options = context.state().config().options().clone();
        assert_eq!(options.execution.time_zone, startup_time_zone);
        assert_eq!(options.execution.batch_size, startup_batch_size);
        assert_eq!(
            metadata.get("timezone").map(String::as_str),
            Some(DEFAULT_TIME_ZONE)
        );
        assert_eq!(
            metadata.get("statement_timeout_ms").map(String::as_str),
            Some("60000")
        );
        assert_eq!(
            metadata.get("search_path").map(String::as_str),
            Some("public, pg_catalog")
        );
    }

    #[test]
    fn reset_parameter_restores_one_setting() {
        let (context, defaults, mut metadata) = startup_defaults();
        let settings = Arc::new(parking_lot::RwLock::new(
            crate::session::SessionSettings::default(),
        ));
        let startup_time_zone = context
            .state()
            .config()
            .options()
            .execution
            .time_zone
            .clone();
        let startup_batch_size = context.state().config().options().execution.batch_size;
        write_config(&context, |config| {
            config.options_mut().execution.time_zone =
                Some("Asia/Tokyo".parse().unwrap());
            config.options_mut().execution.batch_size =
                ConfigNonZeroUsize::try_new(7).expect("a non-zero batch size");
            Ok(())
        })
        .expect("mutate the session config");
        metadata.insert("timezone".to_string(), "Asia/Tokyo".to_string());

        defaults
            .restore_parameter("timezone", &context, &settings, &mut metadata)
            .unwrap();
        assert_eq!(
            context.state().config().options().execution.time_zone,
            startup_time_zone
        );
        assert_eq!(
            metadata.get("timezone").map(String::as_str),
            Some(DEFAULT_TIME_ZONE)
        );
        // A parameter reset leaves the other settings alone.
        assert_eq!(
            context
                .state()
                .config()
                .options()
                .execution
                .batch_size
                .get(),
            7
        );

        defaults
            .restore_parameter(
                "datafusion.execution.batch_size",
                &context,
                &settings,
                &mut metadata,
            )
            .unwrap();
        assert_eq!(
            context.state().config().options().execution.batch_size,
            startup_batch_size
        );

        defaults
            .restore_parameter("statement_timeout", &context, &settings, &mut metadata)
            .unwrap();
        assert_eq!(
            metadata.get("statement_timeout_ms").map(String::as_str),
            Some("60000")
        );
    }

    #[test]
    fn untracked_and_runtime_parameters_are_rejected() {
        let (context, defaults, mut metadata) = startup_defaults();
        let settings = Arc::new(parking_lot::RwLock::new(
            crate::session::SessionSettings::default(),
        ));
        let error = defaults
            .restore_parameter(
                "definitely_not_a_parameter",
                &context,
                &settings,
                &mut metadata,
            )
            .expect_err("an untracked parameter must be rejected");
        assert_eq!(sql_state(&error), Some("42704"));

        let error = defaults
            .restore_parameter(
                "datafusion.runtime.memory_limit",
                &context,
                &settings,
                &mut metadata,
            )
            .expect_err("runtime options cannot be restored");
        assert_eq!(sql_state(&error), Some("0A000"));
    }

    #[test]
    fn invalid_value_error_carries_postgres_sqlstate() {
        let error = invalid_time_zone_value("Not/AZone", None);
        assert_eq!(sql_state(&error), Some("22023"));
        let PgWireError::UserError(info) = error else {
            panic!("expected a user error");
        };
        assert!(info.message.contains("TimeZone"), "{}", info.message);
        assert!(info.message.contains("Not/AZone"), "{}", info.message);
    }

    #[test]
    fn time_travel_values_are_normalized_and_validated() {
        assert_eq!(
            canonical_time_travel("2026-11-20T10:00:00+08:00")
                .expect("a timestamp with an offset")
                .as_deref(),
            Some("2026-11-20T02:00:00.000Z")
        );
        assert_eq!(canonical_time_travel("  ").expect("empty means off"), None);
        assert!(
            canonical_time_travel("2026-11-20T10:00:00").is_err(),
            "a naive timestamp must be refused"
        );
        assert!(canonical_time_travel("not-a-time").is_err());
    }

    #[test]
    fn a_setting_change_makes_an_earlier_plan_stale() {
        let settings = SettingsGeneration::default();
        assert!(
            settings.needs_replan("stmt"),
            "a statement with no recorded plan must be planned again"
        );
        settings.record("stmt");
        assert!(!settings.needs_replan("stmt"));

        settings.bump();
        assert!(
            settings.needs_replan("stmt"),
            "a plan made before the change is stale"
        );
        settings.record("stmt");
        assert!(!settings.needs_replan("stmt"));

        settings.bump();
        settings.record("other");
        assert!(!settings.needs_replan("other"));
        assert!(
            settings.needs_replan("stmt"),
            "recording another statement leaves this one stale"
        );

        settings.forget("stmt");
        assert!(settings.needs_replan("stmt"));
    }

    #[test]
    fn forget_named_keeps_the_unnamed_statement() {
        let settings = SettingsGeneration::default();
        settings.record(DEFAULT_NAME);
        settings.record_acl(DEFAULT_NAME, 1);
        settings.record("first");
        settings.record_acl("first", 1);
        settings.record_acl("acl_only", 2);

        let mut removed = settings.forget_named();
        removed.sort();
        removed.dedup();
        assert_eq!(removed, vec!["acl_only".to_string(), "first".to_string()]);
        assert!(settings.tracks(DEFAULT_NAME));
        assert!(!settings.tracks("first"));
        assert!(!settings.tracks("acl_only"));
    }
}
