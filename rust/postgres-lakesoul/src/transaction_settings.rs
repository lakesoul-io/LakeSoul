// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Session settings that follow transaction blocks.
//!
//! PostgreSQL scopes a `SET` inside a transaction block to that block: an
//! ordinary `SET` survives `COMMIT` and is undone by `ROLLBACK`; a `SET LOCAL`
//! override lasts until the block ends, however it ends; `ROLLBACK TO
//! SAVEPOINT` restores the values current when the savepoint was taken. This
//! module keeps that bookkeeping for the connection settings this server
//! exposes. [`crate::transaction`] snapshots them at `BEGIN` and at every
//! `SAVEPOINT` and restores them when a block or savepoint ends;
//! [`crate::session_settings`], the pgvector hook, the IVM hook and
//! `set_config` record each assignment the block makes.
//!
//! The snapshot covers every place a setting lives:
//!
//! * the DataFusion [`SessionConfig`] (`datafusion.*`, `ivfflat.probes`,
//!   `lakesoul.ivm.enabled` and any other configuration extension);
//! * [`crate::session::SessionSettings`] (`search_path`, `statement_timeout`);
//! * the tracked client metadata (`TimeZone`, `statement_timeout_ms`,
//!   `search_path`, date/interval/bytea styles, `extra_float_digits`,
//!   `application_name`, `default_transaction_read_only`);
//! * [`crate::pg_settings::PgParameters`] overrides (`set_config`,
//!   `lakesoul.read.time_travel`, `idle_in_transaction_session_timeout`,
//!   `row_security`, ...);
//! * the row-security switch in [`crate::policy_rules::PolicySession`].
//!
//! LakeSoul-specific boundaries:
//!
//! * Outside an explicit block, `SET LOCAL` behaves as it does in PostgreSQL
//!   for a single statement: it validates the value and returns a `25P01`
//!   warning without changing the setting. PostgreSQL would also apply it to
//!   the rest of a multi-statement simple-query message, which LakeSoul runs
//!   as an implicit transaction block; a message with explicit transaction
//!   control keeps its own block, and `SET LOCAL TIME ZONE` before the first
//!   explicit control statement is still refused with `0A000` (see
//!   [`set_local_time_zone_positions`]).
//! * `set_config(..., true)` follows an explicit block or a multi-statement
//!   implicit block. Outside any block (a single-statement auto-commit
//!   message) the server has no statement-end callback to drop the local
//!   value, so the value is applied immediately like the previous
//!   implementation; that boundary is recorded with the other `set_config`
//!   limits.
//! * A `COMMIT` answered `40003` follows the failed-`COMMIT` rule too, even
//!   though its block may be published. The server cannot tell the two
//!   outcomes apart, so no choice matches the data in both; restoring the
//!   `BEGIN` values keeps one rule for every `COMMIT` that returns an error,
//!   and the client is told the restored values (`crate::parameter_status`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::common::config::{ConfigField, ConfigTimeZone};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{ContextModifier, Set, Statement};
use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use parking_lot::RwLock;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::response::NoticeResponse;

use crate::cancel::STATEMENT_TIMEOUT_KEY;
use crate::pg_settings::{PgParameters, TIME_TRAVEL_PARAMETER};
use crate::policy_rules::PolicySession;
use crate::server::ConnectionSession;
use crate::session::{PgSession, SessionSettings};
use crate::session_settings::{
    SEARCH_PATH_METADATA_KEY, TIMEZONE_METADATA_KEY, TRACKED_METADATA, config_entry,
    restore_metadata_key, write_config,
};
use crate::transaction::SharedTransaction;

/// The name `PgParameters` uses for the time zone.
const TIME_ZONE_PARAMETER: &str = "TimeZone";
/// SQLSTATE of PostgreSQL's warning for `SET LOCAL` outside a block.
const NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
/// Canonical DataFusion config key of pgvector's `ivfflat.probes`.
pub(crate) const PROBES_CONFIG_KEY: &str = "lakesoul_vector_search.nprobe";
/// Canonical DataFusion config key of `lakesoul.ivm.enabled`.
pub(crate) const IVM_ENABLED_CONFIG_KEY: &str = "lakesoul_ivm.enabled";
/// `idle_in_transaction_session_timeout` parameter name.
pub(crate) const IDLE_TIMEOUT_PARAMETER: &str = "idle_in_transaction_session_timeout";

/// Every place one connection keeps its time zone, captured together so a
/// restoration cannot leave them disagreeing.
///
/// `metadata` is an `Option<Option<String>>` so a partial capture made by
/// `set_config` (which does not touch client metadata) can leave the metadata
/// key unchanged on restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TimeZoneState {
    /// `datafusion.execution.time_zone`: what plans, casts and `now()` use.
    zone: Option<ConfigTimeZone>,
    /// The client metadata the upstream `SET`/`SHOW` paths read.
    metadata: Option<Option<String>>,
    /// The `pg_settings`/`current_setting` override.
    parameter: Option<String>,
}

impl TimeZoneState {
    /// The connection's time zone as it is now.
    pub(crate) fn capture(
        session: &PgSession,
        metadata: &HashMap<String, String>,
    ) -> Self {
        Self {
            zone: session
                .context
                .state()
                .config()
                .options()
                .execution
                .time_zone
                .clone(),
            metadata: Some(metadata.get(TIMEZONE_METADATA_KEY).cloned()),
            parameter: session.parameters.override_value(TIME_ZONE_PARAMETER),
        }
    }

    /// A partial time-zone capture for `set_config`, which has no client
    /// metadata handle.
    fn capture_partial(
        context: Option<&SessionContext>,
        parameters: &PgParameters,
    ) -> Self {
        Self {
            zone: context.and_then(|context| {
                context
                    .state()
                    .config()
                    .options()
                    .execution
                    .time_zone
                    .clone()
            }),
            metadata: None,
            parameter: parameters.override_value(TIME_ZONE_PARAMETER),
        }
    }

    /// Make this the connection's time zone.
    fn apply(
        &self,
        session: &PgSession,
        metadata: &mut HashMap<String, String>,
    ) -> PgWireResult<()> {
        let zone = self.zone.clone();
        write_config(&session.context, move |config| {
            config.options_mut().execution.time_zone = zone;
            Ok(())
        })?;
        if let Some(value) = &self.metadata {
            restore_metadata_key(metadata, TIMEZONE_METADATA_KEY, value.as_deref());
        }
        restore_parameter(
            &session.parameters,
            TIME_ZONE_PARAMETER,
            self.parameter.as_deref(),
        );
        Ok(())
    }
}

/// A snapshot of every connection setting store the server mutates.
#[derive(Debug, Clone, Default)]
pub(crate) struct ConnectionSettingsState {
    config: SessionConfig,
    config_entries: Vec<(String, Option<String>)>,
    settings: SessionSettings,
    metadata: Vec<(&'static str, Option<String>)>,
    parameter_overrides: BTreeMap<&'static str, String>,
    row_security: Option<bool>,
}

impl ConnectionSettingsState {
    /// Snapshot the connection's current settings.
    pub(crate) fn capture(
        session: &PgSession,
        metadata: &HashMap<String, String>,
    ) -> Self {
        let config = session.context.state().config().clone();
        let config_entries = config
            .options()
            .entries()
            .into_iter()
            .map(|entry| (entry.key, entry.value))
            .collect();
        Self {
            config,
            config_entries,
            settings: session.settings.read().clone(),
            metadata: TRACKED_METADATA
                .iter()
                .map(|key| (*key, metadata.get(*key).cloned()))
                .collect(),
            parameter_overrides: session.parameters.overrides_snapshot(),
            row_security: session.policy().map(|policy| policy.row_security()),
        }
    }

    /// True when the two snapshots hold the same effective settings.
    fn same_settings(&self, other: &Self) -> bool {
        self.config_entries == other.config_entries
            && self.settings.search_path == other.settings.search_path
            && self.settings.statement_timeout == other.settings.statement_timeout
            && self.metadata == other.metadata
            && self.parameter_overrides == other.parameter_overrides
            && self.row_security == other.row_security
    }

    /// Make this snapshot the connection's settings.
    fn apply(
        &self,
        session: &PgSession,
        metadata: &mut HashMap<String, String>,
    ) -> PgWireResult<()> {
        let config = self.config.clone();
        write_config(&session.context, move |current| {
            *current = config;
            Ok(())
        })?;
        *session.settings.write() = self.settings.clone();
        for (key, value) in &self.metadata {
            restore_metadata_key(metadata, key, value.as_deref());
        }
        session
            .parameters
            .restore_overrides(self.parameter_overrides.clone());
        if let (Some(policy), Some(enabled)) = (session.policy(), self.row_security) {
            policy.set_row_security(enabled);
        }
        Ok(())
    }
}

/// The setting a `SET`/`RESET`/`set_config` changes, at per-setting
/// granularity so `SET LOCAL` on one setting never hides an ordinary `SET` on
/// another.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum SettingKey {
    TimeZone,
    SearchPath,
    StatementTimeout,
    RowSecurity,
    Config(String),
    Metadata(String),
    Parameter(String),
}

/// Map a SQL/parameter spelling to the setting it changes.
pub(crate) fn setting_key_for_name(name: &str) -> Option<SettingKey> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "timezone" | "time.zone" | "datafusion.execution.time_zone" => {
            Some(SettingKey::TimeZone)
        }
        "search_path" | "schema" => Some(SettingKey::SearchPath),
        "statement_timeout" => Some(SettingKey::StatementTimeout),
        "row_security" => Some(SettingKey::RowSecurity),
        "datestyle"
        | "intervalstyle"
        | "bytea_output"
        | "extra_float_digits"
        | "application_name"
        | "default_transaction_read_only" => Some(SettingKey::Metadata(lower)),
        "ivfflat.probes" => Some(SettingKey::Config(PROBES_CONFIG_KEY.to_string())),
        "lakesoul.ivm.enabled" => {
            Some(SettingKey::Config(IVM_ENABLED_CONFIG_KEY.to_string()))
        }
        TIME_TRAVEL_PARAMETER | IDLE_TIMEOUT_PARAMETER => {
            Some(SettingKey::Parameter(lower))
        }
        _ if lower.starts_with("datafusion.")
            || lower.starts_with("lakesoul_vector_search.")
            || lower.starts_with("lakesoul_ivm.") =>
        {
            Some(SettingKey::Config(lower))
        }
        _ if PgParameters::canonical(&lower).is_some() => {
            Some(SettingKey::Parameter(lower))
        }
        _ => None,
    }
}

/// One setting's value, captured before a `SET LOCAL` override hides it.
#[derive(Debug, Clone)]
enum SettingValue {
    TimeZone(TimeZoneState),
    SearchPath {
        path: Vec<String>,
        metadata: Option<Option<String>>,
        parameter: Option<String>,
    },
    StatementTimeout {
        metadata: Option<Option<String>>,
        settings_timeout: Option<std::time::Duration>,
        parameter: Option<String>,
    },
    RowSecurity {
        parameter: Option<String>,
        enabled: Option<bool>,
    },
    Config {
        key: String,
        value: Option<String>,
    },
    Metadata {
        name: String,
        metadata: Option<Option<String>>,
        parameter: Option<String>,
    },
    Parameter {
        name: String,
        value: Option<String>,
    },
}

fn config_entry_value(context: &SessionContext, key: &str) -> Option<String> {
    config_entry(context.state().config().options(), key)?.value
}

impl SettingValue {
    /// Capture the current value of `key`.
    fn capture(
        key: &SettingKey,
        session: &PgSession,
        metadata: &HashMap<String, String>,
    ) -> Self {
        match key {
            SettingKey::TimeZone => {
                SettingValue::TimeZone(TimeZoneState::capture(session, metadata))
            }
            SettingKey::SearchPath => SettingValue::SearchPath {
                path: session.settings.read().search_path.clone(),
                metadata: Some(metadata.get(SEARCH_PATH_METADATA_KEY).cloned()),
                parameter: session.parameters.override_value("search_path"),
            },
            SettingKey::StatementTimeout => SettingValue::StatementTimeout {
                metadata: Some(metadata.get(STATEMENT_TIMEOUT_KEY).cloned()),
                settings_timeout: session.settings.read().statement_timeout,
                parameter: session.parameters.override_value("statement_timeout"),
            },
            SettingKey::RowSecurity => SettingValue::RowSecurity {
                parameter: session.parameters.override_value("row_security"),
                enabled: session.policy().map(|policy| policy.row_security()),
            },
            SettingKey::Config(key) => SettingValue::Config {
                key: key.clone(),
                value: config_entry_value(&session.context, key),
            },
            SettingKey::Metadata(name) => SettingValue::Metadata {
                name: name.clone(),
                metadata: Some(metadata.get(name.as_str()).cloned()),
                parameter: session.parameters.override_value(name),
            },
            SettingKey::Parameter(name) => SettingValue::Parameter {
                name: name.clone(),
                value: session.parameters.override_value(name),
            },
        }
    }

    /// A capture from the pieces available inside `set_config` (no client
    /// metadata handle).
    fn capture_partial(
        key: &SettingKey,
        parameters: &PgParameters,
        settings: &Arc<RwLock<SessionSettings>>,
        policy: Option<&Arc<PolicySession>>,
        context: Option<&SessionContext>,
    ) -> Self {
        match key {
            SettingKey::TimeZone => SettingValue::TimeZone(
                TimeZoneState::capture_partial(context, parameters),
            ),
            SettingKey::SearchPath => SettingValue::SearchPath {
                path: settings.read().search_path.clone(),
                metadata: None,
                parameter: parameters.override_value("search_path"),
            },
            SettingKey::StatementTimeout => SettingValue::StatementTimeout {
                metadata: None,
                settings_timeout: settings.read().statement_timeout,
                parameter: parameters.override_value("statement_timeout"),
            },
            SettingKey::RowSecurity => SettingValue::RowSecurity {
                parameter: parameters.override_value("row_security"),
                enabled: policy.map(|policy| policy.row_security()),
            },
            SettingKey::Config(key) => SettingValue::Config {
                key: key.clone(),
                value: context.and_then(|context| config_entry_value(context, key)),
            },
            SettingKey::Metadata(name) => SettingValue::Metadata {
                name: name.clone(),
                metadata: None,
                parameter: parameters.override_value(name),
            },
            SettingKey::Parameter(name) => SettingValue::Parameter {
                name: name.clone(),
                value: parameters.override_value(name),
            },
        }
    }

    /// Add the client metadata a [`Self::capture_partial`] left out.
    ///
    /// `set_config` never writes the metadata, so until a `SET LOCAL` of the
    /// same setting does, it still holds the session value.
    fn complete_metadata(&mut self, metadata: &HashMap<String, String>) {
        let (slot, key) = match self {
            SettingValue::TimeZone(state) => (&mut state.metadata, TIMEZONE_METADATA_KEY),
            SettingValue::SearchPath { metadata, .. } => {
                (metadata, SEARCH_PATH_METADATA_KEY)
            }
            SettingValue::StatementTimeout { metadata, .. } => {
                (metadata, STATEMENT_TIMEOUT_KEY)
            }
            SettingValue::Metadata { name, metadata, .. } => (metadata, name.as_str()),
            SettingValue::RowSecurity { .. }
            | SettingValue::Config { .. }
            | SettingValue::Parameter { .. } => return,
        };
        slot.get_or_insert_with(|| metadata.get(key).cloned());
    }

    /// Take over what an ordinary `set_config` just wrote.
    ///
    /// It makes the new value the session value, but it writes only some of
    /// the places a `SET LOCAL` changed. Those become the values to restore;
    /// the others still go back to what the `SET LOCAL` hid.
    fn adopt_set_config(
        &mut self,
        parameters: &PgParameters,
        settings: &RwLock<SessionSettings>,
        policy: Option<&PolicySession>,
    ) {
        match self {
            SettingValue::TimeZone(state) => {
                state.parameter = parameters.override_value(TIME_ZONE_PARAMETER);
            }
            SettingValue::SearchPath {
                path, parameter, ..
            } => {
                *path = settings.read().search_path.clone();
                *parameter = parameters.override_value("search_path");
            }
            SettingValue::StatementTimeout { parameter, .. } => {
                *parameter = parameters.override_value("statement_timeout");
            }
            SettingValue::RowSecurity { parameter, enabled } => {
                *parameter = parameters.override_value("row_security");
                *enabled = policy.map(|policy| policy.row_security());
            }
            SettingValue::Metadata {
                name, parameter, ..
            } => *parameter = parameters.override_value(name),
            SettingValue::Parameter { name, value } => {
                *value = parameters.override_value(name);
            }
            // `set_config` does not reach configuration options.
            SettingValue::Config { .. } => {}
        }
    }

    fn apply(
        &self,
        session: &PgSession,
        metadata: &mut HashMap<String, String>,
    ) -> PgWireResult<()> {
        match self {
            SettingValue::TimeZone(state) => state.apply(session, metadata),
            SettingValue::SearchPath {
                path,
                metadata: value,
                parameter,
            } => {
                session.settings.write().search_path = path.clone();
                if let Some(value) = value {
                    restore_metadata_key(
                        metadata,
                        SEARCH_PATH_METADATA_KEY,
                        value.as_deref(),
                    );
                }
                restore_parameter(
                    &session.parameters,
                    "search_path",
                    parameter.as_deref(),
                );
                Ok(())
            }
            SettingValue::StatementTimeout {
                metadata: value,
                settings_timeout,
                parameter,
            } => {
                if let Some(value) = value {
                    restore_metadata_key(
                        metadata,
                        STATEMENT_TIMEOUT_KEY,
                        value.as_deref(),
                    );
                }
                session.settings.write().statement_timeout = *settings_timeout;
                restore_parameter(
                    &session.parameters,
                    "statement_timeout",
                    parameter.as_deref(),
                );
                Ok(())
            }
            SettingValue::RowSecurity { parameter, enabled } => {
                restore_parameter(
                    &session.parameters,
                    "row_security",
                    parameter.as_deref(),
                );
                if let (Some(policy), Some(enabled)) = (session.policy(), enabled) {
                    policy.set_row_security(*enabled);
                }
                Ok(())
            }
            SettingValue::Config { key, value } => {
                let key = key.clone();
                match value {
                    Some(value) => {
                        let value = value.clone();
                        write_config(&session.context, move |config| {
                            config.options_mut().set(&key, &value)
                        })
                    }
                    None => write_config(&session.context, move |config| {
                        config.options_mut().reset(&key)
                    }),
                }
            }
            SettingValue::Metadata {
                name,
                metadata: value,
                parameter,
            } => {
                if let Some(value) = value {
                    restore_metadata_key(metadata, name, value.as_deref());
                }
                restore_parameter(&session.parameters, name, parameter.as_deref());
                Ok(())
            }
            SettingValue::Parameter { name, value } => {
                restore_parameter(&session.parameters, name, value.as_deref());
                Ok(())
            }
        }
    }
}

fn restore_parameter(parameters: &PgParameters, name: &str, value: Option<&str>) {
    match value {
        Some(value) => {
            parameters.set(name, value);
        }
        None => {
            parameters.reset(name);
        }
    }
}

/// The settings side of one open transaction block.
#[derive(Debug, Clone, Default)]
pub(crate) struct BlockSettings {
    /// The connection's settings at `BEGIN`.
    begin: ConnectionSettingsState,
    /// Session values hidden by a `SET LOCAL` override, per setting.
    local: BTreeMap<SettingKey, SettingValue>,
}

/// The settings a `SAVEPOINT` captured; `ROLLBACK TO` restores them.
#[derive(Debug, Clone)]
pub(crate) struct SettingsMark {
    state: ConnectionSettingsState,
    local: BTreeMap<SettingKey, SettingValue>,
}

impl BlockSettings {
    /// A block that begins with the connection's `current` settings.
    pub(crate) fn begin(current: ConnectionSettingsState) -> Self {
        Self {
            begin: current,
            local: BTreeMap::new(),
        }
    }

    /// The savepoint record for the block's `current` settings.
    pub(crate) fn mark(&self, current: ConnectionSettingsState) -> SettingsMark {
        SettingsMark {
            state: current,
            local: self.local.clone(),
        }
    }

    /// Return to `mark`; the result is the settings to restore.
    pub(crate) fn rollback_to(&mut self, mark: &SettingsMark) -> ConnectionSettingsState {
        self.local = mark.local.clone();
        mark.state.clone()
    }

    /// The settings `ROLLBACK` (and a failed block's `COMMIT`) restores.
    pub(crate) fn at_begin(&self) -> &ConnectionSettingsState {
        &self.begin
    }

    /// An ordinary `SET`/`RESET` of `key`: the new value is the session value.
    fn session_assignment(&mut self, key: &SettingKey) {
        self.local.remove(key);
    }

    /// `RESET ALL`: every setting becomes an ordinary session assignment.
    fn session_assignment_all(&mut self) {
        self.local.clear();
    }

    /// A `SET LOCAL` of `key`: remember the session value it hides, unless an
    /// earlier override for the same setting already did.
    fn local_assignment(
        &mut self,
        key: SettingKey,
        hidden: impl FnOnce() -> SettingValue,
    ) -> &mut SettingValue {
        self.local.entry(key).or_insert_with(hidden)
    }

    fn is_empty_local(&self) -> bool {
        self.local.is_empty()
    }
}

/// The connection's open block, or `None` outside one.
fn open_block_session(client: &dyn HookClient) -> Option<Arc<ConnectionSession>> {
    let session = client.session_extensions().get::<ConnectionSession>()?;
    crate::transaction::is_open(&session, client.transaction_status()).then_some(session)
}

/// Record an ordinary (session-level) setting assignment. Outside a block
/// there is nothing to record.
pub(crate) fn note_session_assignment(client: &dyn HookClient, key: SettingKey) {
    let Some(session) = open_block_session(client) else {
        return;
    };
    if let Some(state) = session.transaction.lock().as_mut() {
        state.settings.session_assignment(&key);
    }
}

/// Record an ordinary `RESET ALL`.
pub(crate) fn note_session_assignment_all(client: &dyn HookClient) {
    let Some(session) = open_block_session(client) else {
        return;
    };
    if let Some(state) = session.transaction.lock().as_mut() {
        state.settings.session_assignment_all();
    }
}

/// Record a `SET LOCAL` before it is applied. Returns `false` outside a block,
/// where PostgreSQL warns and changes nothing.
pub(crate) fn note_local_assignment(client: &dyn HookClient, key: SettingKey) -> bool {
    let Some(session) = open_block_session(client) else {
        return false;
    };
    let mut block = session.transaction.lock();
    let Some(state) = block.as_mut() else {
        return false;
    };
    let session_ref = Arc::clone(&session);
    state
        .settings
        .local_assignment(key.clone(), || {
            SettingValue::capture(&key, &session_ref.session, client.metadata())
        })
        .complete_metadata(client.metadata());
    true
}

/// Record a `set_config(…, true)` before it is applied, from inside query
/// execution.
pub(crate) fn note_local_set_config(
    transaction: &SharedTransaction,
    key: &SettingKey,
    parameters: &PgParameters,
    settings: &Arc<RwLock<SessionSettings>>,
    policy: Option<&Arc<PolicySession>>,
    context: Option<&SessionContext>,
) {
    if let Some(state) = transaction.lock().as_mut() {
        state.settings.local_assignment(key.clone(), || {
            SettingValue::capture_partial(key, parameters, settings, policy, context)
        });
    }
}

/// Record a `set_config(…, false)` after it was applied, from inside query
/// execution.
pub(crate) fn note_session_set_config(
    transaction: &SharedTransaction,
    key: &SettingKey,
    parameters: &PgParameters,
    settings: &RwLock<SessionSettings>,
    policy: Option<&PolicySession>,
) {
    if let Some(state) = transaction.lock().as_mut()
        && let Some(hidden) = state.settings.local.get_mut(key)
    {
        hidden.adopt_set_config(parameters, settings, policy);
    }
}

/// Make `target` the connection's settings.
pub(crate) fn restore(
    connection: &ConnectionSession,
    metadata: &mut HashMap<String, String>,
    target: &ConnectionSettingsState,
) -> PgWireResult<()> {
    let current = ConnectionSettingsState::capture(&connection.session, metadata);
    if current.same_settings(target) {
        return Ok(());
    }
    target.apply(&connection.session, metadata)?;
    // A logical plan embeds settings it was planned under, so a statement
    // prepared before the restoration must be planned again.
    connection.settings.bump();
    Ok(())
}

/// Restore the session values hidden by `SET LOCAL` overrides when a block
/// commits, keeping ordinary assignments made in the same block.
pub(crate) fn restore_local(
    connection: &ConnectionSession,
    metadata: &mut HashMap<String, String>,
    block: &BlockSettings,
) -> PgWireResult<()> {
    if block.is_empty_local() {
        return Ok(());
    }
    for value in block.local.values() {
        value.apply(&connection.session, metadata)?;
    }
    connection.settings.bump();
    Ok(())
}

/// PostgreSQL's `25P01` warning for `SET LOCAL` outside a transaction block.
pub(crate) async fn warn_set_local_outside_block(
    client: &mut dyn HookClient,
) -> PgWireResult<()> {
    client
        .send_message(PgWireBackendMessage::NoticeResponse(NoticeResponse::from(
            ErrorInfo::new(
                "WARNING".to_string(),
                NO_ACTIVE_SQL_TRANSACTION.to_string(),
                "SET LOCAL can only be used in transaction blocks".to_string(),
            ),
        )))
        .await
}

/// True for `SET LOCAL` of the time zone, in either spelling.
fn is_set_local_time_zone(statement: &Statement) -> bool {
    match statement {
        Statement::Set(Set::SetTimeZone { local, .. }) => *local,
        Statement::Set(Set::SingleAssignment {
            scope: Some(ContextModifier::Local),
            hivevar: false,
            variable,
            ..
        }) => {
            variable.0.len() == 1
                && variable.0[0]
                    .as_ident()
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case("timezone"))
        }
        _ => false,
    }
}

/// The positions of `SET LOCAL TIME ZONE` statements in a multi-statement
/// simple-query message.
///
/// PostgreSQL runs such a message as an implicit transaction block, so a
/// `SET LOCAL` there applies to the statements after it. LakeSoul opens that
/// implicit block for ordinary multi-statement messages; this check remains
/// for messages that contain explicit transaction control (where the implicit
/// block is not opened) and for a `SET LOCAL` before any explicit block.
pub(crate) fn set_local_time_zone_positions(statements: &[String]) -> Vec<usize> {
    if statements.len() < 2 {
        return Vec::new();
    }
    let parser = PostgresCompatibilityParser::new();
    statements
        .iter()
        .enumerate()
        .filter(|(_, sql)| {
            parser
                .parse(sql)
                .is_ok_and(|parsed| parsed.iter().any(is_set_local_time_zone))
        })
        .map(|(index, _)| index)
        .collect()
}

/// The refusal for a `SET LOCAL TIME ZONE` that shares its simple-query
/// message without an explicit block.
pub(crate) fn refuse_set_local_in_batch() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "0A000".to_string(),
        "SET LOCAL cannot run before an explicit transaction block in a \
         multi-statement simple-query message; start the block with BEGIN first"
            .to_string(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zone(name: &str) -> TimeZoneState {
        TimeZoneState {
            zone: Some(name.parse().expect("valid time zone")),
            metadata: Some(Some(name.to_string())),
            parameter: Some(name.to_string()),
        }
    }

    #[test]
    fn rollback_restores_begin_and_commit_keeps_the_session_value() {
        let mut block = BlockSettings::begin(ConnectionSettingsState::default());
        block.session_assignment(&SettingKey::TimeZone);
        assert_eq!(block.local.len(), 0);
        block.local_assignment(SettingKey::TimeZone, || {
            SettingValue::TimeZone(zone("America/New_York"))
        });
        assert_eq!(block.local.len(), 1);
        block.session_assignment(&SettingKey::TimeZone);
        assert!(block.local.is_empty());
        block.local_assignment(SettingKey::TimeZone, || {
            SettingValue::TimeZone(zone("UTC"))
        });
        block.local_assignment(SettingKey::TimeZone, || {
            SettingValue::TimeZone(zone("Asia/Tokyo"))
        });
        assert_eq!(block.local.len(), 1);
    }

    /// `set_config` has no client metadata: what it left out is filled in by
    /// the first `SET LOCAL` after it, and never changed again.
    #[test]
    fn set_local_completes_what_set_config_hid() {
        let name = "application_name";
        let mut block = BlockSettings::begin(ConnectionSettingsState::default());
        let hidden = block.local_assignment(SettingKey::Metadata(name.into()), || {
            SettingValue::Metadata {
                name: name.into(),
                metadata: None,
                parameter: None,
            }
        });
        for current in ["session", "local"] {
            hidden.complete_metadata(&HashMap::from([(name.into(), current.into())]));
            let SettingValue::Metadata { metadata, .. } = &*hidden else {
                panic!("the hidden value changed its kind");
            };
            assert_eq!(*metadata, Some(Some("session".to_string())));
        }
    }

    #[test]
    fn set_local_is_per_setting() {
        let mut block = BlockSettings::begin(ConnectionSettingsState::default());
        block.local_assignment(SettingKey::SearchPath, || SettingValue::SearchPath {
            path: vec!["public".into()],
            metadata: None,
            parameter: None,
        });
        block.session_assignment(&SettingKey::TimeZone);
        assert_eq!(block.local.len(), 1);
        block.session_assignment(&SettingKey::SearchPath);
        assert!(block.local.is_empty());
    }

    #[test]
    fn set_local_in_a_batch_is_found() {
        let statements = vec![
            "SET LOCAL TIME ZONE 'America/New_York'".to_string(),
            "SELECT 1".to_string(),
            "SET LOCAL timezone = 'UTC'".to_string(),
            "SET TIME ZONE 'UTC'".to_string(),
        ];
        assert_eq!(set_local_time_zone_positions(&statements), vec![0, 2]);
        assert!(
            set_local_time_zone_positions(&["SET LOCAL TIME ZONE 'UTC'".to_string()])
                .is_empty(),
            "a single statement is not a batch"
        );
    }

    #[test]
    fn setting_keys_cover_supported_settings() {
        assert_eq!(setting_key_for_name("TimeZone"), Some(SettingKey::TimeZone));
        assert_eq!(
            setting_key_for_name("datafusion.execution.time_zone"),
            Some(SettingKey::TimeZone)
        );
        assert_eq!(
            setting_key_for_name("search_path"),
            Some(SettingKey::SearchPath)
        );
        assert_eq!(
            setting_key_for_name("statement_timeout"),
            Some(SettingKey::StatementTimeout)
        );
        assert_eq!(
            setting_key_for_name("ivfflat.probes"),
            Some(SettingKey::Config(PROBES_CONFIG_KEY.to_string()))
        );
        assert_eq!(
            setting_key_for_name("lakesoul.ivm.enabled"),
            Some(SettingKey::Config(IVM_ENABLED_CONFIG_KEY.to_string()))
        );
        assert_eq!(
            setting_key_for_name("lakesoul.read.time_travel"),
            Some(SettingKey::Parameter(TIME_TRAVEL_PARAMETER.to_string()))
        );
        assert_eq!(
            setting_key_for_name("datestyle"),
            Some(SettingKey::Metadata("datestyle".to_string()))
        );
        assert_eq!(
            setting_key_for_name("datafusion.execution.batch_size"),
            Some(SettingKey::Config(
                "datafusion.execution.batch_size".to_string()
            ))
        );
    }
}
