// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `ParameterStatus` for settings that change after startup.
//!
//! Drivers keep the last value the server reported for some parameters. Like
//! PostgreSQL, the server compares the current values with the last reported
//! ones just before `ReadyForQuery` and sends those that differ. No statement
//! has to report its own change, so `SET`, `SET LOCAL`, `RESET`, `set_config`
//! and every way a transaction block restores settings are covered alike.

use std::collections::{BTreeMap, HashMap};

use datafusion_postgres::pgwire;
use futures::{Sink, SinkExt};
use parking_lot::Mutex;
use pgwire::api::ClientInfo;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::startup::ParameterStatus;

use crate::server::ConnectionSession;

/// The parameters reported when they change. PostgreSQL 18 reports the same
/// ones except `bytea_output` and `extra_float_digits`, which this server has
/// always reported on `SET`.
const REPORTED: [&str; 8] = [
    "application_name",
    "bytea_output",
    "DateStyle",
    "default_transaction_read_only",
    "extra_float_digits",
    "IntervalStyle",
    "search_path",
    "TimeZone",
];

/// The values the client was last told, by parameter.
pub(crate) struct ReportedParameters(Mutex<BTreeMap<&'static str, String>>);

impl ReportedParameters {
    /// Start from the parameters `sent` during startup.
    pub(crate) fn new(sent: &HashMap<String, String>) -> Self {
        Self(Mutex::new(
            REPORTED
                .iter()
                .filter_map(|name| Some((*name, sent.get(*name)?.clone())))
                .collect(),
        ))
    }

    /// Record `current` and return what the client has to be told. A parameter
    /// startup did not send is only recorded.
    fn update(
        &self,
        current: impl IntoIterator<Item = (&'static str, String)>,
    ) -> Vec<(&'static str, String)> {
        let mut reported = self.0.lock();
        current
            .into_iter()
            .filter(|(name, value)| {
                reported
                    .insert(name, value.clone())
                    .is_some_and(|previous| previous != *value)
            })
            .collect()
    }
}

/// The value reported for `name`: the one `SHOW` displays.
fn current_value(
    session: &ConnectionSession,
    client: &(impl ClientInfo + ?Sized),
    name: &'static str,
) -> String {
    let session = &session.session;
    match name {
        "search_path" => {
            crate::search_path::format_search_path(&session.settings.read().search_path)
        }
        _ => session.parameters.display_value(client, name),
    }
}

/// Send a `ParameterStatus` for every reported parameter whose value is not
/// the one the client was last told. Called just before `ReadyForQuery`.
pub(crate) async fn report_changes<C>(client: &mut C) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let extensions = client.session_extensions();
    let (Some(session), Some(reported)) = (
        extensions.get::<ConnectionSession>(),
        extensions.get::<ReportedParameters>(),
    ) else {
        return Ok(());
    };
    let changed = reported.update(
        REPORTED
            .iter()
            .map(|name| (*name, current_value(&session, &*client, name))),
    );
    for (name, value) in changed {
        client
            .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                name.to_string(),
                value,
            )))
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_changes_are_reported() {
        let sent = HashMap::from([
            ("DateStyle".to_string(), "ISO, YMD".to_string()),
            ("server_version".to_string(), "14.0".to_string()),
        ]);
        let reported = ReportedParameters::new(&sent);
        let at = |style: &str, bytea: &str| {
            reported.update([
                ("DateStyle", style.to_string()),
                ("bytea_output", bytea.to_string()),
            ])
        };
        // `bytea_output` was not sent at startup: recorded, not reported.
        assert!(at("ISO, YMD", "hex").is_empty());
        assert_eq!(
            at("ISO, DMY", "hex"),
            [("DateStyle", "ISO, DMY".to_string())]
        );
        assert!(at("ISO, DMY", "hex").is_empty());
        assert_eq!(
            at("ISO, YMD", "escape"),
            [
                ("DateStyle", "ISO, YMD".to_string()),
                ("bytea_output", "escape".to_string())
            ]
        );
    }
}
