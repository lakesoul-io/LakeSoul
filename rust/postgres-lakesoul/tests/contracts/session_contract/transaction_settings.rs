// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `TimeZone` follows transaction blocks the way PostgreSQL's does.
//!
//! One script of transaction scenarios runs on LakeSoul and on the PostgreSQL
//! reference, once over the simple protocol (one statement per wire message)
//! and once over the extended protocol. At every checkpoint each backend
//! reports:
//!
//! * `SHOW TimeZone` over both protocols;
//! * a cast whose result depends on the execution time zone, as simple-query
//!   text and as an extended-protocol binary instant;
//! * the same cast through a statement prepared before any setting changed,
//!   so a stale plan would show the old zone;
//! * the `TimeZone` value of the last `ParameterStatus` its driver received;
//! * the same readings from a peer connection, which must stay on UTC.
//!
//! The readings are checked against the expected zone, and the LakeSoul
//! transcript must equal PostgreSQL's.

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use tokio_postgres::{Client, Statement};

use super::common;
use crate::support::{Harness, ParameterProbe, compare};

const INSTANT_SQL: &str =
    "SELECT CAST(TIMESTAMP '2020-01-01 00:00:00.123456' AS TIMESTAMPTZ) AS instant";
const UTC: &str = "UTC";
const NEW_YORK: &str = "America/New_York";
const TOKYO: &str = "Asia/Tokyo";
/// A statement that fails on both backends, leaving a block failed.
const FAILING: &str = "SELECT * FROM missing_table_xyz";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    /// One simple-query message per statement.
    Simple,
    /// Parse/Bind/Execute per statement.
    Extended,
}

/// One step of a scenario.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// Must succeed.
    Run(&'static str),
    /// Must fail with a server error (and so fail an open block).
    Fail(&'static str),
    /// Checkpoint: the connection's effective zone is this one.
    Expect(&'static str),
    /// The notices received since the last checkpoint have these SQLSTATEs.
    Notices(&'static [&'static str]),
}

use Step::{Expect, Fail, Notices, Run};

/// The scenarios, each starting and ending on UTC.
fn scenarios(protocol: Protocol) -> Vec<(&'static str, Vec<Step>)> {
    let mut scenarios = vec![
        (
            // The reported reproduction.
            "rollback-restores-set",
            vec![
                Run("SET TIME ZONE 'UTC'"),
                Run("BEGIN"),
                Run("SET TIME ZONE 'America/New_York'"),
                Expect(NEW_YORK),
                Run("ROLLBACK"),
                Expect(UTC),
            ],
        ),
        (
            "commit-keeps-set",
            vec![
                Run("BEGIN"),
                Run("SET timezone = 'America/New_York'"),
                Run("COMMIT"),
                Expect(NEW_YORK),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ),
        (
            "set-local-expires-at-commit",
            vec![
                Run("BEGIN"),
                Run("SET LOCAL TIME ZONE 'America/New_York'"),
                Expect(NEW_YORK),
                Run("COMMIT"),
                Expect(UTC),
            ],
        ),
        (
            "set-local-expires-at-rollback",
            vec![
                Run("BEGIN"),
                Run("SET LOCAL timezone = 'America/New_York'"),
                Expect(NEW_YORK),
                Run("ROLLBACK"),
                Expect(UTC),
            ],
        ),
        (
            "commit-keeps-session-value-under-local",
            vec![
                Run("BEGIN"),
                Run("SET TIME ZONE 'Asia/Tokyo'"),
                Run("SET LOCAL TIME ZONE 'America/New_York'"),
                Expect(NEW_YORK),
                Run("COMMIT"),
                Expect(TOKYO),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ),
        (
            "set-after-local-is-the-session-value",
            vec![
                Run("BEGIN"),
                Run("SET LOCAL TIME ZONE 'America/New_York'"),
                Run("SET TIME ZONE 'Asia/Tokyo'"),
                Expect(TOKYO),
                Run("SET LOCAL timezone TO 'America/New_York'"),
                Expect(NEW_YORK),
                Run("COMMIT"),
                Expect(TOKYO),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ),
        (
            "failed-block-rollback",
            vec![
                Run("BEGIN"),
                Run("SET TIME ZONE 'America/New_York'"),
                Fail(FAILING),
                Run("ROLLBACK"),
                Expect(UTC),
            ],
        ),
        (
            "failed-block-commit",
            vec![
                Run("BEGIN"),
                Run("SET TIME ZONE 'America/New_York'"),
                Run("SET LOCAL TIME ZONE 'Asia/Tokyo'"),
                Fail(FAILING),
                // PostgreSQL answers with the ROLLBACK tag and rolls back.
                Run("COMMIT"),
                Expect(UTC),
            ],
        ),
        (
            "rollback-to-savepoint",
            vec![
                Run("BEGIN"),
                Run("SET TIME ZONE 'America/New_York'"),
                Run("SAVEPOINT a"),
                Run("SET LOCAL TIME ZONE 'Asia/Tokyo'"),
                Expect(TOKYO),
                Run("ROLLBACK TO SAVEPOINT a"),
                Expect(NEW_YORK),
                Run("SET TIME ZONE 'Asia/Tokyo'"),
                Run("RELEASE SAVEPOINT a"),
                Expect(TOKYO),
                Run("COMMIT"),
                Expect(TOKYO),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ),
        (
            "rollback-to-savepoint-recovers-failed-block",
            vec![
                Run("BEGIN"),
                Run("SET LOCAL TIME ZONE 'America/New_York'"),
                Run("SAVEPOINT a"),
                Run("SET TIME ZONE 'Asia/Tokyo'"),
                Fail(FAILING),
                Run("ROLLBACK TO SAVEPOINT a"),
                Expect(NEW_YORK),
                // The override taken before the savepoint is still local.
                Run("COMMIT"),
                Expect(UTC),
            ],
        ),
        (
            "reset-is-rolled-back",
            vec![
                Run("SET TIME ZONE 'America/New_York'"),
                Run("BEGIN"),
                Run("RESET timezone"),
                Run("ROLLBACK"),
                Expect(NEW_YORK),
                Run("BEGIN"),
                Run("RESET TIME ZONE"),
                Run("ROLLBACK"),
                Expect(NEW_YORK),
                Run("BEGIN"),
                Run("SET TIME ZONE DEFAULT"),
                Run("ROLLBACK"),
                Expect(NEW_YORK),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ),
        (
            // Outside a block PostgreSQL warns (25P01) and changes nothing.
            "set-local-outside-a-block",
            vec![
                Run("SET LOCAL TIME ZONE 'America/New_York'"),
                Notices(&["25P01"]),
                Expect(UTC),
                Run("SET LOCAL timezone = 'America/New_York'"),
                Notices(&["25P01"]),
                Expect(UTC),
            ],
        ),
    ];
    if protocol == Protocol::Simple {
        // A whole block in one message: the statements after BEGIN run in it.
        scenarios.push((
            "block-in-one-message",
            vec![
                Run("BEGIN; SET LOCAL TIME ZONE 'America/New_York'; COMMIT"),
                Expect(UTC),
                Run("BEGIN; SET TIME ZONE 'America/New_York'; ROLLBACK"),
                Expect(UTC),
                Run("BEGIN; SET TIME ZONE 'America/New_York'; COMMIT"),
                Expect(NEW_YORK),
                Run("SET TIME ZONE 'UTC'"),
                Expect(UTC),
            ],
        ));
    }
    scenarios
}

/// What one connection reports at a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reading {
    show_simple: String,
    show_extended: String,
    text: String,
    instant: DateTime<Utc>,
    prepared_instant: DateTime<Utc>,
    parameter_status: Option<String>,
}

/// One backend: the connection under test and an idle peer.
struct Backend {
    label: &'static str,
    client: Client,
    probe: ParameterProbe,
    /// Prepared before any scenario changed a setting.
    prepared: Statement,
    peer: Client,
    peer_probe: ParameterProbe,
    peer_prepared: Statement,
}

impl Backend {
    async fn connect(h: &Harness, label: &'static str) -> Result<Self> {
        let reference = label == "PostgreSQL";
        let connect = || async {
            if reference {
                h.connect_reference_observed().await
            } else {
                h.connect_lake_observed().await
            }
        };
        let (client, probe) = connect().await?;
        let (peer, peer_probe) = connect().await?;
        let prepared = client
            .prepare(INSTANT_SQL)
            .await
            .with_context(|| format!("backend={label}: prepare before any SET"))?;
        let peer_prepared = peer
            .prepare(INSTANT_SQL)
            .await
            .with_context(|| format!("backend={label}: prepare on the peer"))?;
        Ok(Self {
            label,
            client,
            probe,
            prepared,
            peer,
            peer_probe,
            peer_prepared,
        })
    }

    async fn execute(
        &self,
        protocol: Protocol,
        sql: &str,
    ) -> Result<(), tokio_postgres::Error> {
        match protocol {
            Protocol::Simple => self.client.batch_execute(sql).await,
            Protocol::Extended => self.client.execute(sql, &[]).await.map(|_| ()),
        }
    }
}

async fn read(
    client: &Client,
    probe: &ParameterProbe,
    prepared: &Statement,
    context: &str,
) -> Result<Reading> {
    let show = compare::simple(client, "SHOW TimeZone")
        .await
        .with_context(|| format!("{context}: SHOW TimeZone (simple)"))?;
    let show_simple = show
        .rows
        .first()
        .and_then(|row| row.first().cloned().flatten())
        .with_context(|| format!("{context}: SHOW TimeZone returned no value"))?;
    let show_extended: String = client
        .query_one("SHOW TimeZone", &[])
        .await
        .with_context(|| format!("{context}: SHOW TimeZone (extended)"))?
        .try_get(0)
        .with_context(|| format!("{context}: SHOW TimeZone (extended) decode"))?;
    let text = compare::simple(client, INSTANT_SQL)
        .await
        .with_context(|| format!("{context}: {INSTANT_SQL} (simple)"))?
        .rows
        .first()
        .and_then(|row| row.first().cloned().flatten())
        .with_context(|| format!("{context}: {INSTANT_SQL} returned no value"))?;
    let instant = client
        .query_one(INSTANT_SQL, &[])
        .await
        .with_context(|| format!("{context}: {INSTANT_SQL} (extended)"))?
        .try_get(0)
        .with_context(|| format!("{context}: binary TIMESTAMPTZ decode"))?;
    let prepared_instant = client
        .query_one(prepared, &[])
        .await
        .with_context(|| format!("{context}: statement prepared before the SET"))?
        .try_get(0)
        .with_context(|| format!("{context}: prepared binary TIMESTAMPTZ decode"))?;
    let parameter_status = probe.parameter(client, "TimeZone").await?;
    Ok(Reading {
        show_simple,
        show_extended,
        text,
        instant,
        prepared_instant,
        parameter_status,
    })
}

/// The reading every backend must report with `zone` in effect.
fn expected(zone: &str) -> Reading {
    let (text, offset_hours) = match zone {
        UTC => ("2020-01-01 00:00:00.123456+00", 0),
        NEW_YORK => ("2020-01-01 00:00:00.123456-05", 5),
        TOKYO => ("2020-01-01 00:00:00.123456+09", -9),
        other => panic!("no expectation for zone {other}"),
    };
    let instant = "2020-01-01T00:00:00.123456Z"
        .parse::<DateTime<Utc>>()
        .expect("a valid instant")
        + chrono::Duration::hours(offset_hours);
    Reading {
        show_simple: zone.to_string(),
        show_extended: zone.to_string(),
        text: text.to_string(),
        instant,
        prepared_instant: instant,
        parameter_status: Some(zone.to_string()),
    }
}

/// Run every scenario on one backend; returns its transcript of checkpoints.
async fn run_script(backend: &Backend, protocol: Protocol) -> Result<Vec<String>> {
    let mut transcript = Vec::new();
    for (scenario, steps) in scenarios(protocol) {
        for (index, step) in steps.iter().enumerate() {
            let context = format!(
                "case=time-zone-transaction scenario={scenario} step={index} \
                 {step:?} backend={} protocol={protocol:?}",
                backend.label
            );
            match *step {
                Run(sql) => backend
                    .execute(protocol, sql)
                    .await
                    .with_context(|| format!("{context}: expected success"))?,
                Fail(sql) => match backend.execute(protocol, sql).await {
                    Ok(()) => {
                        bail!("{context}: expected a failing statement, actual success")
                    }
                    Err(error) => ensure!(
                        error.as_db_error().is_some(),
                        "{context}: expected a server error, actual {error}"
                    ),
                },
                Expect(zone) => {
                    let actual = read(
                        &backend.client,
                        &backend.probe,
                        &backend.prepared,
                        &context,
                    )
                    .await?;
                    ensure!(
                        actual == expected(zone),
                        "{context}: expected {:?}, actual {actual:?}",
                        expected(zone)
                    );
                    let peer = read(
                        &backend.peer,
                        &backend.peer_probe,
                        &backend.peer_prepared,
                        &format!("{context} peer"),
                    )
                    .await?;
                    ensure!(
                        peer == expected(UTC),
                        "{context}: the peer connection must stay on UTC, actual {peer:?}"
                    );
                    transcript.push(format!("{scenario}#{index}: {actual:?}"));
                }
                Notices(codes) => {
                    let actual = backend.probe.take_notices(&backend.client).await?;
                    ensure!(
                        actual == codes,
                        "{context}: expected notices {codes:?}, actual {actual:?}"
                    );
                    transcript.push(format!("{scenario}#{index}: notices {actual:?}"));
                }
            }
        }
    }
    Ok(transcript)
}

/// Every scenario, both protocols, LakeSoul against PostgreSQL.
pub async fn time_zone_follows_transaction_blocks(h: &Harness) -> Result<()> {
    for protocol in [Protocol::Simple, Protocol::Extended] {
        let lake = Backend::connect(h, "LakeSoul").await?;
        let reference = Backend::connect(h, "PostgreSQL").await?;
        // Drain the notices of connection setup before the first scenario.
        lake.probe.take_notices(&lake.client).await?;
        reference.probe.take_notices(&reference.client).await?;
        let lake_transcript = run_script(&lake, protocol).await?;
        let reference_transcript = run_script(&reference, protocol).await?;
        ensure!(
            lake_transcript == reference_transcript,
            "case=time-zone-transaction protocol={protocol:?}: LakeSoul differs from \
             PostgreSQL\nLakeSoul:   {lake_transcript:#?}\nPostgreSQL: {reference_transcript:#?}"
        );
        eprintln!(
            "sql-compat case=time-zone-transaction protocol={protocol:?} \
             classification=pg-equivalent checkpoints={}",
            lake_transcript.len()
        );
    }
    set_local_in_an_implicit_block_expires(h).await
}

/// A multi-statement simple-query message outside an explicit block runs in
/// one implicit transaction: `SET LOCAL` applies to the following statements
/// in the same message and expires when the message commits.
async fn set_local_in_an_implicit_block_expires(h: &Harness) -> Result<()> {
    let client = h.connect_lake().await?;
    for (sql, expected) in [
        (
            "SET LOCAL TIME ZONE 'America/New_York'; SHOW TimeZone",
            NEW_YORK,
        ),
        (
            "SELECT 1; SET LOCAL timezone = 'America/New_York'; SHOW TimeZone",
            NEW_YORK,
        ),
    ] {
        let context = format!("case=time-zone-set-local-batch SQL={sql}");
        let messages = client
            .simple_query(sql)
            .await
            .with_context(|| format!("{context}: batch must run in an implicit block"))?;
        let mut last = None;
        for message in messages {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
                last = row.get(0).map(str::to_owned);
            }
        }
        ensure!(
            last.as_deref() == Some(expected),
            "{context}: expected SET LOCAL to apply within the batch as {expected:?}, actual {last:?}"
        );
        let zone: String = client.query_one("SHOW TimeZone", &[]).await?.try_get(0)?;
        ensure!(
            zone == UTC,
            "{context}: SET LOCAL must expire at implicit commit, actual {zone:?}"
        );
    }
    eprintln!(
        "sql-compat case=time-zone-set-local-batch classification=pg-equivalent state=expired"
    );
    Ok(())
}

const SETTING_FIELDS: [&str; 7] = [
    "search_path",
    "application_name",
    "DateStyle",
    "IntervalStyle",
    "bytea_output",
    "extra_float_digits",
    "default_transaction_read_only",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Want {
    Baseline,
    Value(&'static str),
}

#[derive(Debug, Clone, Copy)]
enum SettingStep {
    Run(&'static str),
    Fail(&'static str),
    Check(&'static str, Want),
}

use SettingStep::{Check, Fail as FailSetting, Run as RunSetting};

fn setting_scenarios(protocol: Protocol) -> Vec<(&'static str, Vec<SettingStep>)> {
    let mut scenarios = vec![
        (
            "rollback-restores-set",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                RunSetting("SET application_name = 'a3-settings'"),
                RunSetting("SET DateStyle = 'ISO, DMY'"),
                RunSetting("SET IntervalStyle = 'iso_8601'"),
                RunSetting("SET bytea_output = 'escape'"),
                RunSetting("SET extra_float_digits = '0'"),
                Check("search_path", Want::Value("public")),
                Check("application_name", Want::Value("a3-settings")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                Check("IntervalStyle", Want::Value("iso_8601")),
                Check("bytea_output", Want::Value("escape")),
                Check("extra_float_digits", Want::Value("0")),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Baseline),
                Check("application_name", Want::Baseline),
                Check("DateStyle", Want::Baseline),
                Check("IntervalStyle", Want::Baseline),
                Check("bytea_output", Want::Baseline),
                Check("extra_float_digits", Want::Baseline),
            ],
        ),
        (
            "commit-keeps-set",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                RunSetting("SET DateStyle = 'ISO, DMY'"),
                RunSetting("COMMIT"),
                Check("search_path", Want::Value("public")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET search_path = pg_catalog"),
                RunSetting("SET DateStyle = 'ISO, MDY'"),
                Check("search_path", Want::Baseline),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "set-local-expires-at-commit",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL search_path = public"),
                RunSetting("SET LOCAL application_name = 'a3-local'"),
                RunSetting("SET LOCAL DateStyle = 'ISO, DMY'"),
                Check("search_path", Want::Value("public")),
                Check("application_name", Want::Value("a3-local")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("COMMIT"),
                Check("search_path", Want::Baseline),
                Check("application_name", Want::Baseline),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "set-local-expires-at-rollback",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL search_path = public"),
                RunSetting("SET LOCAL bytea_output = 'escape'"),
                Check("search_path", Want::Value("public")),
                Check("bytea_output", Want::Value("escape")),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Baseline),
                Check("bytea_output", Want::Baseline),
            ],
        ),
        (
            "commit-keeps-session-under-local",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                RunSetting("SET LOCAL search_path = pg_catalog"),
                Check("search_path", Want::Value("pg_catalog")),
                RunSetting("COMMIT"),
                Check("search_path", Want::Value("public")),
                RunSetting("SET search_path = pg_catalog"),
                Check("search_path", Want::Baseline),
            ],
        ),
        (
            "ordinary-set-survives-local-of-another-setting",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL search_path = public"),
                RunSetting("SET DateStyle = 'ISO, DMY'"),
                Check("search_path", Want::Value("public")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("COMMIT"),
                Check("search_path", Want::Baseline),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET DateStyle = 'ISO, MDY'"),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "reset-all-is-rolled-back",
            vec![
                RunSetting("SET search_path = public"),
                RunSetting("SET DateStyle = 'ISO, DMY'"),
                RunSetting("BEGIN"),
                RunSetting("RESET ALL"),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Value("public")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET search_path = pg_catalog"),
                RunSetting("SET DateStyle = 'ISO, MDY'"),
                Check("search_path", Want::Baseline),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "savepoint-restores-settings",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                RunSetting("SAVEPOINT a"),
                RunSetting("SET LOCAL search_path = pg_catalog"),
                Check("search_path", Want::Value("pg_catalog")),
                RunSetting("ROLLBACK TO SAVEPOINT a"),
                Check("search_path", Want::Value("public")),
                RunSetting("SET DateStyle = 'ISO, DMY'"),
                RunSetting("RELEASE SAVEPOINT a"),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("COMMIT"),
                Check("search_path", Want::Value("public")),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET search_path = pg_catalog"),
                RunSetting("SET DateStyle = 'ISO, MDY'"),
                Check("search_path", Want::Baseline),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "failed-block-rollback",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                FailSetting(FAILING),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Baseline),
            ],
        ),
        (
            "failed-block-commit",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET search_path = public"),
                RunSetting("SET LOCAL DateStyle = 'ISO, DMY'"),
                FailSetting(FAILING),
                RunSetting("COMMIT"),
                Check("search_path", Want::Baseline),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            // Both spellings store `default_transaction_read_only`; neither
            // changes the open block's own access mode.
            "default-read-only-follows-blocks",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET default_transaction_read_only = on"),
                Check("default_transaction_read_only", Want::Value("on")),
                RunSetting("ROLLBACK"),
                Check("default_transaction_read_only", Want::Baseline),
                RunSetting("BEGIN"),
                RunSetting("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"),
                Check("default_transaction_read_only", Want::Value("on")),
                RunSetting("ROLLBACK"),
                Check("default_transaction_read_only", Want::Baseline),
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL default_transaction_read_only = on"),
                Check("default_transaction_read_only", Want::Value("on")),
                RunSetting("COMMIT"),
                Check("default_transaction_read_only", Want::Baseline),
                RunSetting("BEGIN"),
                RunSetting("SET default_transaction_read_only = on"),
                RunSetting("COMMIT"),
                Check("default_transaction_read_only", Want::Value("on")),
                RunSetting("SET default_transaction_read_only = off"),
                Check("default_transaction_read_only", Want::Baseline),
            ],
        ),
        (
            "set-config-is-rolled-back",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SELECT set_config('search_path', 'public', false)"),
                Check("search_path", Want::Value("public")),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Baseline),
            ],
        ),
        (
            "set-config-local-expires-at-commit",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SELECT set_config('search_path', 'public', true)"),
                Check("search_path", Want::Value("public")),
                RunSetting("COMMIT"),
                Check("search_path", Want::Baseline),
            ],
        ),
        (
            "set-config-local-expires-at-rollback",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SELECT set_config('search_path', 'public', true)"),
                Check("search_path", Want::Value("public")),
                RunSetting("ROLLBACK"),
                Check("search_path", Want::Baseline),
            ],
        ),
        (
            "set-local-after-set-config-expires",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SELECT set_config('application_name', 'a', true)"),
                RunSetting("SET LOCAL application_name = 'b'"),
                Check("application_name", Want::Value("b")),
                RunSetting("SELECT set_config('DateStyle', 'ISO, DMY', true)"),
                RunSetting("SET LOCAL DateStyle = 'ISO, YMD'"),
                Check("DateStyle", Want::Value("ISO, YMD")),
                RunSetting(
                    "SELECT set_config('default_transaction_read_only', 'off', true)",
                ),
                RunSetting("SET LOCAL default_transaction_read_only = on"),
                Check("default_transaction_read_only", Want::Value("on")),
                RunSetting("COMMIT"),
                Check("application_name", Want::Baseline),
                Check("DateStyle", Want::Baseline),
                Check("default_transaction_read_only", Want::Baseline),
            ],
        ),
        (
            "set-config-after-set-local-survives",
            vec![
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL application_name = 'b'"),
                RunSetting("SELECT set_config('application_name', 'c', false)"),
                RunSetting("SET LOCAL application_name = 'd'"),
                Check("application_name", Want::Value("d")),
                RunSetting("COMMIT"),
                Check("application_name", Want::Value("c")),
                RunSetting("SET application_name = 'a3-baseline'"),
                Check("application_name", Want::Baseline),
            ],
        ),
        (
            "date-style-lists",
            vec![
                RunSetting("SET datestyle = ISO, DMY"),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET datestyle TO iso"),
                Check("DateStyle", Want::Value("ISO, DMY")),
                RunSetting("SET datestyle = 'ymd'"),
                Check("DateStyle", Want::Value("ISO, YMD")),
                RunSetting("SET datestyle = SQL, european"),
                Check("DateStyle", Want::Value("SQL, DMY")),
                RunSetting("SET datestyle = postgres, us"),
                Check("DateStyle", Want::Value("Postgres, MDY")),
                RunSetting("SET datestyle = german"),
                Check("DateStyle", Want::Value("German, DMY")),
                RunSetting("SET datestyle = ''"),
                Check("DateStyle", Want::Value("German, DMY")),
                RunSetting("SELECT set_config('DateStyle', 'iso, mdy', false)"),
                Check("DateStyle", Want::Baseline),
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL datestyle = ISO, YMD"),
                Check("DateStyle", Want::Value("ISO, YMD")),
                RunSetting("COMMIT"),
                Check("DateStyle", Want::Baseline),
            ],
        ),
        (
            "the-string-default-is-a-value",
            vec![
                RunSetting("SET application_name = 'default'"),
                Check("application_name", Want::Value("default")),
                RunSetting("SET application_name = 'a3-baseline'"),
                Check("application_name", Want::Baseline),
            ],
        ),
        (
            "invalid-values-are-rejected",
            vec![
                FailSetting("SET datestyle = 'bogus'"),
                FailSetting("SET datestyle = ISO, SQL"),
                FailSetting("SELECT set_config('DateStyle', 'bogus', false)"),
                FailSetting("SET intervalstyle = 'bogus'"),
                FailSetting("SET bytea_output = 'bogus'"),
                FailSetting("SET extra_float_digits = 99"),
                FailSetting("SET LOCAL datestyle = 'bogus'"),
                FailSetting("SET LOCAL lock_timeout = 'bogus'"),
                FailSetting("SET LOCAL transaction_isolation = 'bogus'"),
                FailSetting("SET LOCAL client_min_messages = 'bogus'"),
                FailSetting("SET LOCAL server_version = '1'"),
                Check("DateStyle", Want::Baseline),
                Check("IntervalStyle", Want::Baseline),
                Check("bytea_output", Want::Baseline),
                Check("extra_float_digits", Want::Baseline),
                RunSetting("BEGIN"),
                FailSetting("SET LOCAL lock_timeout = 'bogus'"),
                RunSetting("ROLLBACK"),
                RunSetting("BEGIN"),
                RunSetting("SET LOCAL lock_timeout = 5000"),
                Check("lock_timeout", Want::Value("5s")),
                RunSetting("COMMIT"),
                Check("lock_timeout", Want::Value("0")),
            ],
        ),
    ];
    if protocol == Protocol::Simple {
        scenarios.push((
            "block-in-one-message",
            vec![
                RunSetting("BEGIN; SET LOCAL search_path = public; COMMIT"),
                Check("search_path", Want::Baseline),
                RunSetting("BEGIN; SET search_path = public; ROLLBACK"),
                Check("search_path", Want::Baseline),
                RunSetting("BEGIN; SET search_path = public; COMMIT"),
                Check("search_path", Want::Value("public")),
                RunSetting("SET search_path = pg_catalog"),
                Check("search_path", Want::Baseline),
            ],
        ));
        scenarios.push((
            "implicit-block",
            vec![
                RunSetting("SET LOCAL search_path = public; SELECT 1"),
                Check("search_path", Want::Baseline),
                RunSetting("SELECT set_config('application_name', 'a', true); SELECT 1"),
                Check("application_name", Want::Baseline),
                FailSetting("SET application_name = 'lost'; SET datestyle = 'bogus'"),
                Check("application_name", Want::Baseline),
                RunSetting("SET application_name = 'kept'; SELECT 1"),
                Check("application_name", Want::Value("kept")),
                RunSetting("SET application_name = 'a3-baseline'"),
                Check("application_name", Want::Baseline),
            ],
        ));
    }
    scenarios
}

async fn prepare_setting_baseline(client: &Client) -> Result<()> {
    for sql in [
        "SET search_path = pg_catalog",
        "SET application_name = 'a3-baseline'",
        "SET DateStyle = 'ISO, MDY'",
        "SET IntervalStyle = 'postgres'",
        "SET bytea_output = 'hex'",
        "SET extra_float_digits = '1'",
    ] {
        client
            .batch_execute(sql)
            .await
            .with_context(|| format!("baseline {sql}"))?;
    }
    for (field, expected) in [
        ("search_path", "pg_catalog"),
        ("application_name", "a3-baseline"),
        ("DateStyle", "ISO, MDY"),
        ("IntervalStyle", "postgres"),
        ("bytea_output", "hex"),
        ("extra_float_digits", "1"),
    ] {
        let actual = show_setting(client, field).await?;
        ensure!(
            actual == expected,
            "baseline {field}: expected {expected:?}, actual {actual:?}"
        );
    }
    Ok(())
}

async fn show_setting(client: &Client, field: &str) -> Result<String> {
    client
        .query_one(&format!("SHOW {field}"), &[])
        .await
        .with_context(|| format!("SHOW {field}"))?
        .try_get(0)
        .with_context(|| format!("SHOW {field}: decode"))
}

async fn baseline_settings(client: &Client) -> Result<Vec<(&'static str, String)>> {
    let mut baseline = Vec::new();
    for field in SETTING_FIELDS {
        baseline.push((field, show_setting(client, field).await?));
    }
    Ok(baseline)
}

/// Settings whose changes PostgreSQL reports to the client. `search_path` joined
/// them in PostgreSQL 18, so an older reference may not report it.
const REPORTED_FIELDS: [&str; 4] = [
    "application_name",
    "DateStyle",
    "IntervalStyle",
    "default_transaction_read_only",
];

async fn run_setting_script(
    client: &Client,
    probe: &ParameterProbe,
    protocol: Protocol,
    baseline: &[(&'static str, String)],
) -> Result<Vec<String>> {
    let mut transcript = Vec::new();
    for (scenario, steps) in setting_scenarios(protocol) {
        for (index, step) in steps.iter().enumerate() {
            let context = format!(
                "case=settings-transaction scenario={scenario} step={index} protocol={protocol:?}"
            );
            match *step {
                RunSetting(sql) => {
                    if let Protocol::Simple = protocol {
                        client
                            .batch_execute(sql)
                            .await
                            .with_context(|| format!("{context}: {sql}"))?;
                    } else {
                        client
                            .execute(sql, &[])
                            .await
                            .with_context(|| format!("{context}: {sql}"))?;
                    }
                }
                FailSetting(sql) => match client.batch_execute(sql).await {
                    Ok(()) => bail!("{context}: expected failure, actual success"),
                    Err(error) => {
                        let code = error
                            .code()
                            .with_context(|| {
                                format!(
                                    "{context}: expected server error, actual {error}"
                                )
                            })?
                            .code();
                        transcript.push(format!("{scenario}#{index}: {sql}: {code}"));
                    }
                },
                Check(field, want) => {
                    let actual = show_setting(client, field).await?;
                    // The client must have been told the value `SHOW` displays.
                    let reported = probe.parameter(client, field).await?;
                    ensure!(
                        reported.as_ref().is_none_or(|value| *value == actual)
                            && (reported.is_some() || !REPORTED_FIELDS.contains(&field)),
                        "{context}: {field}: SHOW {actual:?}, last ParameterStatus {reported:?}"
                    );
                    match want {
                        Want::Baseline => {
                            let baseline_value = baseline
                                .iter()
                                .find(|(name, _)| *name == field)
                                .map(|(_, value)| value)
                                .with_context(|| format!("{field} has no baseline"))?;
                            ensure!(
                                actual == *baseline_value,
                                "{context}: {field}: expected baseline {baseline_value:?}, actual {actual:?}"
                            )
                        }
                        Want::Value(expected) => ensure!(
                            actual == expected,
                            "{context}: {field}: expected {expected:?}, actual {actual:?}"
                        ),
                    }
                    let symbolic = match want {
                        Want::Baseline => "baseline".to_string(),
                        Want::Value(value) => format!("{value:?}"),
                    };
                    transcript.push(format!("{scenario}#{index}: {field}={symbolic}"));
                }
            }
        }
    }
    Ok(transcript)
}

/// Differential contract: non-time-zone settings follow transaction blocks
/// exactly as PostgreSQL does.
pub async fn settings_follow_transaction_blocks(h: &Harness) -> Result<()> {
    for protocol in [Protocol::Simple, Protocol::Extended] {
        let (lake, lake_probe) = h.connect_lake_observed().await?;
        let (reference, reference_probe) = h.connect_reference_observed().await?;
        prepare_setting_baseline(&lake).await?;
        prepare_setting_baseline(&reference).await?;
        let lake_baseline = baseline_settings(&lake).await?;
        let reference_baseline = baseline_settings(&reference).await?;
        let lake_transcript =
            run_setting_script(&lake, &lake_probe, protocol, &lake_baseline).await?;
        let reference_transcript = run_setting_script(
            &reference,
            &reference_probe,
            protocol,
            &reference_baseline,
        )
        .await?;
        ensure!(
            lake_transcript == reference_transcript,
            "case=settings-transaction protocol={protocol:?}: LakeSoul differs from PostgreSQL\nLakeSoul:   {lake_transcript:#?}\nPostgreSQL: {reference_transcript:#?}"
        );
        eprintln!(
            "sql-compat case=settings-transaction protocol={protocol:?} \
             classification=pg-equivalent checkpoints={}",
            lake_transcript.len()
        );
    }
    Ok(())
}

async fn show_lakesoul(client: &Client, sql: &str) -> Result<String> {
    client
        .query_one(sql, &[])
        .await
        .with_context(|| sql.to_string())?
        .try_get(0)
        .with_context(|| format!("{sql}: decode"))
}

async fn batch(client: &Client, sql: &str) -> Result<()> {
    client
        .batch_execute(sql)
        .await
        .with_context(|| format!("SQL={sql}"))
}

/// LakeSoul-only transactional settings: DataFusion/extension options,
/// `statement_timeout`, `lakesoul.read.time_travel`,
/// `lakesoul.ivm.enabled`, `row_security`, and `set_config`.
pub async fn lakesoul_settings_follow_transaction_blocks(h: &Harness) -> Result<()> {
    let client = h.connect_lake().await?;
    let peer = h.connect_lake().await?;
    for sql in [
        "SET ivfflat.probes = 3",
        "SET lakesoul.read.time_travel = DEFAULT",
        "SET lakesoul.ivm.enabled = off",
        "SET statement_timeout = '0'",
        "SET row_security = on",
        "SET datafusion.execution.batch_size = 8192",
        "RESET ALL",
    ] {
        batch(&client, sql).await?;
    }
    let probes_baseline = show_lakesoul(&client, "SHOW ivfflat.probes").await?;
    let ivm_baseline = show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await?;
    let travel_baseline =
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?;
    let timeout_baseline = show_lakesoul(&client, "SHOW statement_timeout").await?;
    let row_security_baseline = show_lakesoul(&client, "SHOW row_security").await?;
    let batch_size_baseline: String = query_batch_size(&client).await?;
    let peer_probes = show_lakesoul(&peer, "SHOW ivfflat.probes").await?;

    // ivfflat.probes: ordinary rollback/commit, local commit, savepoint.
    batch(&client, "BEGIN").await?;
    batch(&client, "SET ivfflat.probes = 1").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == "1");
    batch(&client, "ROLLBACK").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == probes_baseline);

    batch(&client, "BEGIN").await?;
    batch(&client, "SET LOCAL ivfflat.probes = 1").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == "1");
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == probes_baseline);

    batch(&client, "BEGIN").await?;
    batch(&client, "SET ivfflat.probes = 1").await?;
    batch(&client, "SAVEPOINT a").await?;
    batch(&client, "SET LOCAL ivfflat.probes = 2").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == "2");
    batch(&client, "ROLLBACK TO SAVEPOINT a").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == "1");
    batch(&client, "ROLLBACK").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == probes_baseline);

    // Extension options by their own names: accepted like `SET`, dropped at
    // COMMIT, and validated.
    let rerank = "SELECT value FROM information_schema.df_settings WHERE name = 'rerank'";
    let rerank_baseline = show_lakesoul(&client, rerank).await?;
    ensure!(rerank_baseline != "exact" && ivm_baseline == "off");
    batch(&client, "BEGIN").await?;
    batch(&client, "SET LOCAL lakesoul_vector_search.nprobe = 5").await?;
    batch(&client, "SET LOCAL lakesoul_vector_search.rerank = 'exact'").await?;
    batch(&client, "SET LOCAL lakesoul_ivm.enabled = true").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == "5");
    ensure!(show_lakesoul(&client, rerank).await? == "exact");
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == "on");
    batch(&client, "SET LOCAL lakesoul_vector_search.nprobe = DEFAULT").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == probes_baseline);
    batch(&client, "SET LOCAL lakesoul_vector_search.nprobe = 6").await?;
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW ivfflat.probes").await? == probes_baseline);
    ensure!(show_lakesoul(&client, rerank).await? == rerank_baseline);
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == ivm_baseline);
    for (sql, sqlstate) in [
        ("SET LOCAL lakesoul_vector_search.nprobe = 'x'", "22023"),
        ("SET LOCAL lakesoul_vector_search.bogus = 1", "42704"),
        // Values this server cannot honor are refused, not stored.
        ("SET LOCAL transaction_isolation = 'serializable'", "0A000"),
        ("SET LOCAL client_encoding = 'LATIN1'", "0A000"),
        ("SET LOCAL standard_conforming_strings = off", "0A000"),
        ("SET LOCAL lakesoul.current_domain = 'other'", "55P02"),
    ] {
        let error = client
            .batch_execute(sql)
            .await
            .err()
            .with_context(|| format!("{sql}: expected {sqlstate}, actual success"))?;
        common::ensure_sqlstate(&error, sqlstate, sql)?;
    }

    // DataFusion config options.
    batch(&client, "BEGIN").await?;
    batch(&client, "SET datafusion.execution.batch_size = 17").await?;
    ensure!(query_batch_size(&client).await? == "17");
    batch(&client, "ROLLBACK").await?;
    ensure!(query_batch_size(&client).await? == batch_size_baseline);
    batch(&client, "BEGIN").await?;
    batch(&client, "SET LOCAL datafusion.execution.batch_size = 17").await?;
    ensure!(query_batch_size(&client).await? == "17");
    batch(&client, "COMMIT").await?;
    ensure!(query_batch_size(&client).await? == batch_size_baseline);

    // lakesoul.read.time_travel (including the new SET LOCAL support).
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        "SET lakesoul.read.time_travel = '2026-11-20T10:00:00+08:00'",
    )
    .await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == "2026-11-20T02:00:00.000Z"
    );
    batch(&client, "ROLLBACK").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == travel_baseline
    );
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        "SET LOCAL lakesoul.read.time_travel = '2026-11-20T10:00:00+08:00'",
    )
    .await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == "2026-11-20T02:00:00.000Z"
    );
    batch(&client, "COMMIT").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == travel_baseline
    );
    // Outside a block SET LOCAL warns 25P01 and changes nothing; the value is
    // validated before the warning.
    batch(
        &client,
        "SET LOCAL lakesoul.read.time_travel = '2026-11-20T10:00:00Z'",
    )
    .await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == travel_baseline
    );

    // lakesoul.ivm.enabled.
    let toggled_ivm = if ivm_baseline == "on" { "off" } else { "on" };
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        &format!("SET lakesoul.ivm.enabled = {toggled_ivm}"),
    )
    .await?;
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == toggled_ivm);
    batch(&client, "ROLLBACK").await?;
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == ivm_baseline);
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        &format!("SET LOCAL lakesoul.ivm.enabled = {toggled_ivm}"),
    )
    .await?;
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == toggled_ivm);
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW lakesoul.ivm.enabled").await? == ivm_baseline);

    // statement_timeout.
    batch(&client, "BEGIN").await?;
    batch(&client, "SET statement_timeout = '5s'").await?;
    ensure!(show_lakesoul(&client, "SHOW statement_timeout").await? != timeout_baseline);
    batch(&client, "ROLLBACK").await?;
    ensure!(show_lakesoul(&client, "SHOW statement_timeout").await? == timeout_baseline);
    batch(&client, "BEGIN").await?;
    batch(&client, "SET LOCAL statement_timeout = '7s'").await?;
    ensure!(show_lakesoul(&client, "SHOW statement_timeout").await? != timeout_baseline);
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW statement_timeout").await? == timeout_baseline);
    // A `set_config` before the `SET LOCAL` must not make it outlive the block.
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        "SELECT set_config('statement_timeout', '50s', true)",
    )
    .await?;
    batch(&client, "SET LOCAL statement_timeout = '7s'").await?;
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW statement_timeout").await? == timeout_baseline);
    batch(&client, "RESET statement_timeout").await?;

    // The same for the access mode: the next block must accept a write.
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        "SELECT set_config('default_transaction_read_only', 'off', true)",
    )
    .await?;
    batch(&client, "SET LOCAL default_transaction_read_only = on").await?;
    batch(&client, "COMMIT").await?;
    batch(&client, "BEGIN").await?;
    batch(
        &client,
        "CREATE TABLE a3_still_writable (id BIGINT NOT NULL PRIMARY KEY)",
    )
    .await?;
    batch(&client, "ROLLBACK").await?;

    // row_security.
    batch(&client, "BEGIN").await?;
    batch(&client, "SET row_security = off").await?;
    ensure!(show_lakesoul(&client, "SHOW row_security").await? == "off");
    batch(&client, "ROLLBACK").await?;
    ensure!(show_lakesoul(&client, "SHOW row_security").await? == row_security_baseline);
    batch(&client, "BEGIN").await?;
    batch(&client, "SET LOCAL row_security = off").await?;
    ensure!(show_lakesoul(&client, "SHOW row_security").await? == "off");
    batch(&client, "COMMIT").await?;
    ensure!(show_lakesoul(&client, "SHOW row_security").await? == row_security_baseline);

    // set_config(..., false/true) follows the explicit block.
    batch(&client, "BEGIN").await?;
    batch(&client, "SELECT set_config('lakesoul.read.time_travel', '2026-11-20T10:00:00+08:00', false)").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == "2026-11-20T02:00:00.000Z"
    );
    batch(&client, "ROLLBACK").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == travel_baseline
    );
    batch(&client, "BEGIN").await?;
    batch(&client, "SELECT set_config('lakesoul.read.time_travel', '2026-11-20T10:00:00+08:00', true)").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == "2026-11-20T02:00:00.000Z"
    );
    batch(&client, "COMMIT").await?;
    ensure!(
        show_lakesoul(&client, "SHOW lakesoul.read.time_travel").await?
            == travel_baseline
    );

    // Peer connection isolation.
    ensure!(
        show_lakesoul(&peer, "SHOW ivfflat.probes").await? == peer_probes,
        "a peer connection must keep its own settings"
    );
    eprintln!(
        "sql-compat case=lakesoul-settings-transaction classification=lakesoul-only state=ok"
    );
    Ok(())
}

async fn query_batch_size(client: &Client) -> Result<String> {
    client
        .query_one(
            "SELECT value FROM information_schema.df_settings \
             WHERE name = 'datafusion.execution.batch_size'",
            &[],
        )
        .await
        .context("read datafusion.execution.batch_size")?
        .try_get(0)
        .context("decode datafusion.execution.batch_size")
}
