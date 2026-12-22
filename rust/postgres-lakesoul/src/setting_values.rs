// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Validation of PostgreSQL parameter values.
//!
//! [`canonical_value`] accepts what PostgreSQL accepts for a parameter and
//! returns the value `SHOW` displays. The parameters with a parser of their
//! own (`TimeZone`, `search_path`, `row_security`,
//! `idle_in_transaction_session_timeout`, `lakesoul.read.time_travel`) are
//! validated where they are assigned.

use datafusion_postgres::pgwire::error::PgWireError;

use crate::pg_error::user_error;
use crate::pg_settings::is_settable;
use crate::transaction::{
    format_timeout_millis, parse_bool_setting, parse_timeout_millis,
};

/// Why a parameter does not take a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ValueError {
    /// PostgreSQL rejects the value too (`22023`).
    Invalid,
    /// PostgreSQL accepts the value, this server cannot honor it (`0A000`).
    Unsupported,
    /// The parameter is read-only (`55P02`).
    ReadOnly,
}

impl ValueError {
    /// The error a statement assigning `value` to `name` reports.
    pub(crate) fn into_pg_error(self, name: &str, value: &str) -> PgWireError {
        match self {
            Self::Invalid => user_error("22023", invalid_value_message(name, value)),
            Self::Unsupported => user_error(
                "0A000",
                format!("parameter \"{name}\" does not support the value \"{value}\""),
            ),
            Self::ReadOnly => {
                user_error("55P02", format!("parameter \"{name}\" cannot be changed"))
            }
        }
    }
}

/// PostgreSQL's message for a value a parameter does not take.
pub(crate) fn invalid_value_message(name: &str, value: &str) -> String {
    format!("invalid value for parameter \"{name}\": \"{value}\"")
}

/// Validate `raw` for the parameter `name` (lower case) and return the value
/// `SHOW` displays. `current` is the parameter's current value: a `DateStyle`
/// that names only the style or only the field order keeps the other part.
pub(crate) fn canonical_value(
    name: &str,
    raw: &str,
    current: &str,
) -> Result<String, ValueError> {
    match name {
        "application_name" => Ok(raw.to_string()),
        "datestyle" => date_style(raw, current).ok_or(ValueError::Invalid),
        "intervalstyle" => one_of(
            raw,
            &["postgres", "postgres_verbose", "sql_standard", "iso_8601"],
        ),
        "bytea_output" => one_of(raw, &["escape", "hex"]),
        "xmloption" => one_of(raw, &["content", "document"]),
        "client_min_messages" => one_of(
            raw,
            &[
                "debug5", "debug4", "debug3", "debug2", "debug1", "debug", "log", "info",
                "notice", "warning", "error",
            ],
        )
        .map(|level| match level.as_str() {
            "debug" => "debug2".to_string(),
            _ => level,
        }),
        "extra_float_digits" => raw
            .trim()
            .parse::<i32>()
            .ok()
            .filter(|digits| (-15..=3).contains(digits))
            .map(|digits| digits.to_string())
            .ok_or(ValueError::Invalid),
        "default_transaction_read_only" | "check_function_bodies" => boolean(raw),
        "lock_timeout" | "statement_timeout" => parse_timeout_millis(raw)
            .map(format_timeout_millis)
            .ok_or(ValueError::Invalid),
        // Every block runs at READ COMMITTED, and PostgreSQL treats READ
        // UNCOMMITTED as the same level.
        "transaction_isolation" | "default_transaction_isolation" => {
            match raw.trim().to_ascii_lowercase().as_str() {
                level @ ("read committed" | "read uncommitted") => Ok(level.to_string()),
                "repeatable read" | "serializable" => Err(ValueError::Unsupported),
                _ => Err(ValueError::Invalid),
            }
        }
        // The server only speaks UTF-8.
        "client_encoding" => {
            let encoding: String = raw
                .chars()
                .filter(char::is_ascii_alphanumeric)
                .map(|letter| letter.to_ascii_lowercase())
                .collect();
            match encoding.as_str() {
                "utf8" | "unicode" => Ok("UTF8".to_string()),
                _ => Err(ValueError::Unsupported),
            }
        }
        // Clients set this to `on`, the only behavior the parser has.
        "standard_conforming_strings" => match boolean(raw)?.as_str() {
            "on" => Ok("on".to_string()),
            _ => Err(ValueError::Unsupported),
        },
        "session_authorization" => Err(ValueError::Unsupported),
        _ if !is_settable(name) => Err(ValueError::ReadOnly),
        // Never store a value nothing validated.
        _ => Err(ValueError::Unsupported),
    }
}

fn boolean(raw: &str) -> Result<String, ValueError> {
    parse_bool_setting(raw)
        .map(|value| if value { "on" } else { "off" }.to_string())
        .ok_or(ValueError::Invalid)
}

fn one_of(raw: &str, values: &[&str]) -> Result<String, ValueError> {
    values
        .iter()
        .find(|value| value.eq_ignore_ascii_case(raw))
        .map(|value| value.to_string())
        .ok_or(ValueError::Invalid)
}

/// PostgreSQL's `check_datestyle`: a comma-separated list with at most one
/// output style and one field order, matched by the prefixes PostgreSQL uses.
fn date_style(raw: &str, current: &str) -> Option<String> {
    fn assign(slot: &mut Option<&'static str>, value: &'static str) -> Option<()> {
        // Naming the same part twice is only valid with the same value.
        (*slot.get_or_insert(value) == value).then_some(())
    }
    fn split(value: &str) -> (&str, &str) {
        value.split_once(", ").unwrap_or((value, "MDY"))
    }

    let mut style = None;
    let mut order = None;
    let mut order_from_german = false;
    // An empty list changes nothing.
    let items = (!raw.trim().is_empty()).then(|| raw.split(','));
    for item in items.into_iter().flatten() {
        let item = item.trim().trim_matches('"').to_ascii_lowercase();
        match item.as_str() {
            "iso" => assign(&mut style, "ISO")?,
            "german" => {
                assign(&mut style, "German")?;
                order_from_german = true;
            }
            "ymd" => assign(&mut order, "YMD")?,
            "dmy" => assign(&mut order, "DMY")?,
            "mdy" | "us" => assign(&mut order, "MDY")?,
            _ if item.starts_with("sql") => assign(&mut style, "SQL")?,
            _ if item.starts_with("postgres") => assign(&mut style, "Postgres")?,
            _ if item.starts_with("euro") => assign(&mut order, "DMY")?,
            _ if item.starts_with("noneuro") => assign(&mut order, "MDY")?,
            _ => return None,
        }
    }
    let (current_style, current_order) = split(current);
    let order = order
        .or(order_from_german.then_some("DMY"))
        .unwrap_or(current_order);
    Some(format!("{}, {order}", style.unwrap_or(current_style)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(name: &str, raw: &str) -> Result<String, ValueError> {
        canonical_value(name, raw, "ISO, YMD")
    }

    #[test]
    fn date_styles_follow_postgres() {
        for (raw, expected) in [
            ("ISO, MDY", "ISO, MDY"),
            ("iso,dmy", "ISO, DMY"),
            ("ISO", "ISO, YMD"),
            ("DMY", "ISO, DMY"),
            ("European, SQL", "SQL, DMY"),
            ("postgresql, us", "Postgres, MDY"),
            ("german", "German, DMY"),
            ("ymd, german", "German, YMD"),
            ("ISO, ISO", "ISO, YMD"),
            ("", "ISO, YMD"),
        ] {
            assert_eq!(value("datestyle", raw).as_deref(), Ok(expected), "{raw}");
        }
        for raw in ["bogus", "ISO, SQL", "ISO, DMY, MDY", "ISO,"] {
            assert_eq!(value("datestyle", raw), Err(ValueError::Invalid), "{raw}");
        }
    }

    #[test]
    fn values_are_validated_and_canonical() {
        for (name, raw, expected) in [
            ("intervalstyle", "ISO_8601", "iso_8601"),
            ("bytea_output", "HEX", "hex"),
            ("extra_float_digits", "-15", "-15"),
            ("client_min_messages", "DEBUG", "debug2"),
            ("lock_timeout", "5000", "5s"),
            ("check_function_bodies", "false", "off"),
            ("client_encoding", "utf-8", "UTF8"),
            ("standard_conforming_strings", "on", "on"),
            ("transaction_isolation", "Read Committed", "read committed"),
            ("application_name", "default", "default"),
        ] {
            assert_eq!(value(name, raw).as_deref(), Ok(expected), "{name}={raw}");
        }
        for (name, raw, expected) in [
            ("intervalstyle", "bogus", ValueError::Invalid),
            ("extra_float_digits", "4", ValueError::Invalid),
            ("lock_timeout", "bogus", ValueError::Invalid),
            ("transaction_isolation", "bogus", ValueError::Invalid),
            (
                "transaction_isolation",
                "serializable",
                ValueError::Unsupported,
            ),
            ("client_encoding", "LATIN1", ValueError::Unsupported),
            (
                "standard_conforming_strings",
                "off",
                ValueError::Unsupported,
            ),
            ("server_version", "1", ValueError::ReadOnly),
            ("is_superuser", "off", ValueError::ReadOnly),
            ("lakesoul.current_domain", "x", ValueError::ReadOnly),
        ] {
            assert_eq!(value(name, raw), Err(expected), "{name}={raw}");
        }
    }

    /// A settable parameter must take its own default, here or where it is
    /// assigned, so adding one without a validator fails.
    #[test]
    fn every_settable_parameter_has_a_validator() {
        const ASSIGNED_ELSEWHERE: [&str; 5] = [
            "idle_in_transaction_session_timeout",
            "lakesoul.read.time_travel",
            "row_security",
            "search_path",
            "TimeZone",
        ];
        for (name, default) in crate::pg_settings::settable_defaults() {
            if !ASSIGNED_ELSEWHERE.contains(&name) {
                assert_eq!(
                    value(&name.to_ascii_lowercase(), default).as_deref(),
                    Ok(default),
                    "{name}"
                );
            }
        }
    }
}
