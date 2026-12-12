// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Session settings that follow transaction blocks.
//!
//! PostgreSQL scopes a `SET` inside a transaction block to that block: an
//! ordinary `SET` survives `COMMIT` and is undone by `ROLLBACK`; a `SET LOCAL`
//! override lasts until the block ends, however it ends; `ROLLBACK TO
//! SAVEPOINT` restores the values current when the savepoint was taken. This
//! module keeps that bookkeeping for the settings this server makes
//! transactional. [`crate::transaction`] snapshots them at `BEGIN` and at every
//! `SAVEPOINT` and restores them when a block or savepoint ends;
//! [`crate::session_settings`] records each assignment the block makes.
//!
//! # Which settings participate
//!
//! Only `TimeZone`. That means every PostgreSQL spelling the settings hook
//! answers: `SET [SESSION | LOCAL] TIME ZONE`, `SET [SESSION | LOCAL] timezone
//! = | TO`, `... DEFAULT`, `RESET timezone`, `RESET TIME ZONE` and the time
//! zone part of `RESET ALL`. A restoration covers every place the connection
//! keeps the zone: the execution time zone that plans and `now()` read, the
//! client metadata, and the `pg_settings` override. When the zone that
//! `SHOW TimeZone` reports changes, the connection's prepared statements are
//! replanned and the client gets a `TimeZone` `ParameterStatus`, as PostgreSQL
//! reports a `GUC_REPORT` parameter whose value changed.
//!
//! LakeSoul-specific boundaries:
//!
//! * Other settings (`statement_timeout`, `search_path`, the date/interval
//!   styles, `datafusion.*`, `ivfflat.probes`, `lakesoul.*`, `set_config`
//!   values) are still applied immediately and are **not** restored by
//!   `ROLLBACK`, and `RESET ALL` inside a block restores only the time zone on
//!   `ROLLBACK`. `SET LOCAL` of `lakesoul.read.time_travel` and of
//!   `lakesoul.ivm.enabled` stays refused with `0A000`.
//! * Outside an explicit block, `SET LOCAL TIME ZONE` behaves as it does in
//!   PostgreSQL for a single statement: it validates the value and returns a
//!   `25P01` warning, and the zone does not change. PostgreSQL would also apply
//!   it to the rest of a multi-statement simple-query message, which runs as an
//!   implicit block; LakeSoul has no implicit blocks, so such a message is
//!   refused with `0A000` instead (see [`set_local_time_zone_positions`]).
//! * When a `COMMIT` fails, settings go back to their values at `BEGIN`,
//!   because PostgreSQL aborts a transaction whose commit fails. A `COMMIT`
//!   cancelled while it publishes leaves the committed session values in
//!   effect.
//! * A `COMMIT` answered `40003` follows the failed-`COMMIT` rule too, even
//!   though its block may be published. The server cannot tell the two
//!   outcomes apart, so no choice matches the data in both; restoring the
//!   `BEGIN` values keeps one rule for every `COMMIT` that returns an error,
//!   and the restored `TimeZone` is reported before the error.
//! * The `SET datafusion.execution.time_zone` alias goes through the upstream
//!   `SET` hook. `ROLLBACK` still restores the zone it wrote, and a block that
//!   uses it counts as making an ordinary (session) assignment.

use std::collections::HashMap;

use datafusion::common::config::ConfigTimeZone;
use datafusion::sql::sqlparser::ast::{ContextModifier, Set, Statement};
use datafusion_postgres::datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::pgwire;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::server::ConnectionSession;
use crate::session::PgSession;
use crate::session_settings::{
    TIMEZONE_METADATA_KEY, send_time_zone_status, write_config,
};

/// The name `PgParameters` and `ParameterStatus` use for the time zone.
const TIME_ZONE_PARAMETER: &str = "TimeZone";
/// What `SHOW TimeZone` reports for an unset execution time zone.
const DEFAULT_TIME_ZONE: &str = "UTC";

/// Every place one connection keeps its time zone, captured together so a
/// restoration cannot leave them disagreeing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TimeZoneState {
    /// `datafusion.execution.time_zone`: what plans, casts and `now()` use.
    zone: Option<ConfigTimeZone>,
    /// The client metadata the upstream `SET`/`SHOW` paths read.
    metadata: Option<String>,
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
            metadata: metadata.get(TIMEZONE_METADATA_KEY).cloned(),
            parameter: session.parameters.override_value(TIME_ZONE_PARAMETER),
        }
    }

    /// The value `SHOW TimeZone` and `ParameterStatus` report.
    fn reported(&self) -> &str {
        self.zone
            .as_ref()
            .map(|zone| zone.as_str())
            .unwrap_or(DEFAULT_TIME_ZONE)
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
        match &self.metadata {
            Some(value) => {
                metadata.insert(TIMEZONE_METADATA_KEY.to_string(), value.clone());
            }
            None => {
                metadata.remove(TIMEZONE_METADATA_KEY);
            }
        }
        match &self.parameter {
            Some(value) => {
                session.parameters.set(TIME_ZONE_PARAMETER, value);
            }
            None => {
                session.parameters.reset(TIME_ZONE_PARAMETER);
            }
        }
        Ok(())
    }
}

/// The settings side of one open transaction block.
///
/// For one setting, PostgreSQL's per-level GUC stack comes down to two values:
/// the value as the block began, which `ROLLBACK` restores, and the
/// value `COMMIT` keeps. While no `SET LOCAL` override is in effect, `COMMIT`
/// keeps the current value. An override saves the session value it hides; a
/// later ordinary `SET` replaces both, so that value is the one `COMMIT`
/// keeps.
#[derive(Debug, Clone, Default)]
pub(crate) struct BlockSettings {
    /// The connection's settings at `BEGIN`.
    begin: TimeZoneState,
    /// The session value a `SET LOCAL` override hides, `None` when the
    /// current value is the session value.
    session: Option<TimeZoneState>,
}

/// The settings a `SAVEPOINT` captured; `ROLLBACK TO` restores them.
#[derive(Debug, Clone, Default)]
pub(crate) struct SettingsMark {
    current: TimeZoneState,
    session: Option<TimeZoneState>,
}

impl BlockSettings {
    /// A block that begins with the connection's `current` settings.
    pub(crate) fn begin(current: TimeZoneState) -> Self {
        Self {
            begin: current,
            session: None,
        }
    }

    /// The savepoint record for the block's `current` settings.
    pub(crate) fn mark(&self, current: TimeZoneState) -> SettingsMark {
        SettingsMark {
            current,
            session: self.session.clone(),
        }
    }

    /// Return to `mark`; the result is the time zone to restore.
    pub(crate) fn rollback_to(&mut self, mark: &SettingsMark) -> TimeZoneState {
        self.session = mark.session.clone();
        mark.current.clone()
    }

    /// The settings `ROLLBACK` (and a failed block's `COMMIT`) restores.
    pub(crate) fn at_begin(&self) -> &TimeZoneState {
        &self.begin
    }

    /// The settings a successful `COMMIT` restores: the session value a
    /// `SET LOCAL` override hides, `None` when the current value stays.
    pub(crate) fn at_commit(&self) -> Option<&TimeZoneState> {
        self.session.as_ref()
    }

    /// An ordinary `SET`/`RESET`: the new value is the session value.
    fn session_assignment(&mut self) {
        self.session = None;
    }

    /// A `SET LOCAL`: remember the session value it hides, unless an earlier
    /// override already did (that one is still the session value).
    fn local_assignment(&mut self, current: TimeZoneState) {
        if self.session.is_none() {
            self.session = Some(current);
        }
    }
}

/// The connection's open block, or `None` outside one.
///
/// Uses [`crate::transaction::is_open`]: a block whose `BEGIN` never reached
/// the client is not a block for settings either.
fn open_block_session(
    client: &dyn HookClient,
) -> Option<std::sync::Arc<ConnectionSession>> {
    let session = client.session_extensions().get::<ConnectionSession>()?;
    crate::transaction::is_open(&session, client.transaction_status()).then_some(session)
}

/// Record an ordinary (session-level) time zone assignment: `SET`, `RESET`,
/// `SET ... DEFAULT`, `RESET ALL`. Outside a block there is nothing to record.
pub(crate) fn note_session_time_zone(client: &dyn HookClient) {
    let Some(session) = open_block_session(client) else {
        return;
    };
    if let Some(state) = session.transaction.lock().as_mut() {
        state.settings.session_assignment();
    }
}

/// Record a `SET LOCAL TIME ZONE` before it is applied. Returns `false`
/// outside a block, where PostgreSQL warns and changes nothing.
pub(crate) fn note_local_time_zone(client: &dyn HookClient) -> bool {
    let Some(session) = open_block_session(client) else {
        return false;
    };
    let current = TimeZoneState::capture(&session.session, client.metadata());
    let mut block = session.transaction.lock();
    let Some(state) = block.as_mut() else {
        return false;
    };
    state.settings.local_assignment(current);
    true
}

/// Make `target` the connection's time zone.
///
/// Returns the zone to report in a `ParameterStatus` when the reported value
/// changed; nothing is reported (and no plan goes stale) when the block left
/// the zone as it found it.
pub(crate) fn restore(
    connection: &ConnectionSession,
    metadata: &mut HashMap<String, String>,
    target: &TimeZoneState,
) -> PgWireResult<Option<String>> {
    let current = TimeZoneState::capture(&connection.session, metadata);
    if current == *target {
        return Ok(None);
    }
    target.apply(&connection.session, metadata)?;
    // A logical plan embeds the time zone it was planned under, so a
    // statement prepared before the restoration must be planned again.
    connection.settings.bump();
    Ok((current.reported() != target.reported()).then(|| target.reported().to_string()))
}

/// Send the `ParameterStatus` a [`restore`] asked for.
pub(crate) async fn report(
    client: &mut dyn HookClient,
    changed: Option<String>,
) -> PgWireResult<()> {
    match changed {
        Some(zone) => send_time_zone_status(client, zone).await,
        None => Ok(()),
    }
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
/// `SET LOCAL` there applies to the statements after it. LakeSoul has no
/// implicit blocks: the server refuses the statement when no explicit block is
/// open at that point (a `BEGIN` earlier in the message opens one).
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
        "SET LOCAL cannot be combined with other statements in one simple-query \
         message outside a transaction block: implicit transaction support for \
         multi-statement batches is not available yet; use an explicit BEGIN block"
            .to_string(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zone(name: &str) -> TimeZoneState {
        TimeZoneState {
            zone: Some(name.parse().expect("valid time zone")),
            metadata: Some(name.to_string()),
            parameter: Some(name.to_string()),
        }
    }

    #[test]
    fn rollback_restores_begin_and_commit_keeps_the_session_value() {
        let mut block = BlockSettings::begin(zone("UTC"));
        assert_eq!(
            block.at_commit(),
            None,
            "nothing set: COMMIT keeps the current zone"
        );

        block.session_assignment();
        assert_eq!(block.at_commit(), None, "an ordinary SET survives COMMIT");
        assert_eq!(block.at_begin(), &zone("UTC"));

        // SET 'America/New_York'; SET LOCAL 'Asia/Tokyo'; SET LOCAL 'Europe/Paris'
        block.local_assignment(zone("America/New_York"));
        block.local_assignment(zone("Asia/Tokyo"));
        assert_eq!(
            block.at_commit(),
            Some(&zone("America/New_York")),
            "COMMIT drops the overrides and keeps the session value under them"
        );
        assert_eq!(
            block.at_begin(),
            &zone("UTC"),
            "ROLLBACK still restores BEGIN"
        );

        // An ordinary SET after SET LOCAL becomes the session value.
        block.session_assignment();
        assert_eq!(block.at_commit(), None);
    }

    #[test]
    fn rollback_to_savepoint_restores_the_marked_values() {
        let mut block = BlockSettings::begin(zone("UTC"));
        block.local_assignment(zone("UTC"));
        // SAVEPOINT a while the local override 'America/New_York' is current.
        let mark = block.mark(zone("America/New_York"));
        block.session_assignment();

        let restored = block.rollback_to(&mark);
        assert_eq!(restored, zone("America/New_York"));
        assert_eq!(
            block.at_commit(),
            Some(&zone("UTC")),
            "the override in effect at the savepoint is local again"
        );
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
}
