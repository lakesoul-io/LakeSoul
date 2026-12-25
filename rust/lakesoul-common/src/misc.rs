use std::{
    collections::HashMap,
    fmt::{self, Debug, Display},
    ops::{Deref, DerefMut},
};

use jiff::{
    Timestamp, Zoned,
    tz::{self},
};
use tracing_subscriber::fmt::time::FormatTime;

pub use jiff::tz::TimeZone;

#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretMap(HashMap<String, String>);

impl SecretMap {
    const REDACTED: &'static str = "[REDACTED]";

    pub fn new() -> Self {
        Self(HashMap::new())
    }

    fn is_sensitive(key: &str) -> bool {
        matches!(key, "fs.s3a.access.key" | "fs.s3a.secret.key" | "password")
    }

    fn redacted_value<'a>(key: &str, value: &'a str) -> &'a str {
        if Self::is_sensitive(key) {
            Self::REDACTED
        } else {
            value
        }
    }

    pub fn into_inner(self) -> HashMap<String, String> {
        self.0
    }

    /// Wraps an existing options map.
    pub fn from_map(map: HashMap<String, String>) -> Self {
        Self(map)
    }
}

impl Debug for SecretMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();

        for (key, value) in &self.0 {
            map.entry(key, &Self::redacted_value(key, value));
        }

        map.finish()
    }
}

impl Display for SecretMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;

        let mut first = true;

        for (key, value) in &self.0 {
            if !first {
                f.write_str(", ")?;
            }
            first = false;

            write!(f, "{key}={}", Self::redacted_value(key, value))?;
        }

        f.write_str("}")
    }
}

impl IntoIterator for SecretMap {
    type Item = (String, String);
    type IntoIter = std::collections::hash_map::IntoIter<String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a SecretMap {
    type Item = (&'a String, &'a String);
    type IntoIter = std::collections::hash_map::Iter<'a, String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Deref for SecretMap {
    type Target = HashMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SecretMap {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<HashMap<String, String>> for SecretMap {
    fn from(value: HashMap<String, String>) -> Self {
        Self(value)
    }
}

impl From<SecretMap> for HashMap<String, String> {
    fn from(value: SecretMap) -> Self {
        value.0
    }
}

/// IANA time zone for service log timestamps; unset or empty means UTC.
const LOG_TIME_ZONE_ENV: &str = "LAKESOUL_LOG_TIME_ZONE";

/// Log timer that renders the current instant in a fixed time zone and format.
pub struct JiffTime {
    tz: TimeZone,
    fmt: String,
}

impl JiffTime {
    /// The service log timer: RFC 3339 with milliseconds, in UTC unless
    /// `LAKESOUL_LOG_TIME_ZONE` names another zone. `TZ` is ignored.
    ///
    /// Call once, during logging setup. An invalid setting falls back to UTC
    /// with a warning on stderr, as no tracing subscriber is installed yet.
    pub fn log_from_env() -> Self {
        let name = std::env::var_os(LOG_TIME_ZONE_ENV).unwrap_or_default();
        let (tz, error) = resolve_log_time_zone(&name.to_string_lossy());
        if let Some(error) = error {
            eprintln!("ignoring invalid {LOG_TIME_ZONE_ENV}, logging in UTC: {error}");
        }
        Self::rfc3339(tz)
    }

    /// RFC 3339 with milliseconds: `Z` for UTC, a numeric offset otherwise.
    fn rfc3339(tz: TimeZone) -> Self {
        let fmt = if tz == TimeZone::UTC {
            "%Y-%m-%dT%H:%M:%S%.3fZ"
        } else {
            "%Y-%m-%dT%H:%M:%S%.3f%:z"
        };
        Self {
            tz,
            fmt: fmt.into(),
        }
    }

    pub fn beijing(fmt: impl Into<String>) -> Self {
        Self {
            tz: TimeZone::fixed(tz::offset(8)), // UTC+8
            fmt: fmt.into(),
        }
    }
    pub fn now(&self) -> Zoned {
        self.at(Timestamp::now())
    }
    pub fn format(&self) -> String {
        self.format_at(Timestamp::now())
    }

    fn at(&self, instant: Timestamp) -> Zoned {
        instant.to_zoned(self.tz.clone())
    }

    fn format_at(&self, instant: Timestamp) -> String {
        self.at(instant).strftime(&self.fmt).to_string()
    }
}

/// Resolves a `LAKESOUL_LOG_TIME_ZONE` value, falling back to UTC. The error
/// says why a non-empty value was rejected.
fn resolve_log_time_zone(name: &str) -> (TimeZone, Option<jiff::Error>) {
    if name.is_empty() {
        return (TimeZone::UTC, None);
    }
    match TimeZone::get(name) {
        Ok(tz) => (tz, None),
        Err(error) => (TimeZone::UTC, Some(error)),
    }
}

impl FormatTime for JiffTime {
    fn format_time(
        &self,
        w: &mut tracing_subscriber::fmt::format::Writer<'_>,
    ) -> std::fmt::Result {
        write!(w, "{}", self.format())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Formats an instant that is already the next day in UTC+8.
    fn format_with(setting: &str) -> (String, Option<jiff::Error>) {
        let instant = "2026-12-31T16:30:05.0079Z".parse().unwrap();
        let (tz, error) = resolve_log_time_zone(setting);
        (JiffTime::rfc3339(tz).format_at(instant), error)
    }

    #[test]
    fn log_time_defaults_to_utc() {
        for setting in ["", "UTC"] {
            let (formatted, error) = format_with(setting);
            assert_eq!(formatted, "2026-12-31T16:30:05.007Z");
            assert!(error.is_none());
        }
    }

    #[test]
    fn log_time_zone_override_uses_numeric_offset() {
        let (formatted, error) = format_with("Asia/Shanghai");
        assert!(error.is_none(), "{error:?}");
        assert_eq!(formatted, "2027-01-01T00:30:05.007+08:00");
    }

    #[test]
    fn invalid_log_time_zone_falls_back_to_utc() {
        for setting in ["Not/AZone", "+08:00", " "] {
            let (formatted, error) = format_with(setting);
            assert_eq!(formatted, "2026-12-31T16:30:05.007Z");
            assert!(error.is_some(), "{setting:?} was accepted");
        }
    }
}
