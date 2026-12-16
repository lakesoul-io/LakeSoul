// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Command-line dispatch tests for the merged `lakesoul` binary. They check
//! that each role receives its own parser, so `--help`, `--version` and every
//! existing endpoint/worker flag keep working behind the subcommand.

use std::process::Command;

fn lakesoul() -> Command {
    Command::new(env!("CARGO_BIN_EXE_lakesoul"))
}

fn output(args: &[&str]) -> (i32, String, String) {
    let output = lakesoul()
        .args(args)
        .env_remove("LAKESOUL_PG_URL")
        .env_remove("LAKESOUL_PG_USERNAME")
        .env_remove("LAKESOUL_PG_PASSWORD")
        .output()
        .expect("run lakesoul");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn top_level_help_lists_the_roles() {
    let (code, stdout, stderr) = output(&["--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    for role in [
        "pg_endpoint",
        "worker",
        "subscribe",
        "index_maintenance",
        "subscription_runner",
    ] {
        assert!(stdout.contains(role), "missing {role} in:\n{stdout}");
    }
}

#[test]
fn endpoint_help_comes_from_the_endpoint_parser() {
    let (code, stdout, stderr) = output(&["pg_endpoint", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("--warehouse-prefix"), "{stdout}");
    assert!(stdout.contains("--tls-cert"), "{stdout}");
    assert!(stdout.contains("--subscription-runner"), "{stdout}");
    assert!(stdout.contains("--index-maintenance-executor"), "{stdout}");
}

#[test]
fn index_maintenance_help_lists_the_unified_flags() {
    let (code, stdout, stderr) = output(&["index_maintenance", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    for flag in ["--once", "--table-id", "--stats", "--object-store-options"] {
        assert!(stdout.contains(flag), "missing {flag} in:\n{stdout}");
    }
    // The old role-specific tuning and manual GC flags are gone.
    for legacy in [
        "--profile",
        "--gc-vector-index-pages",
        "--gc-cursor-file",
        "--trigger-consolidation",
        "--microbatch",
    ] {
        assert!(
            !stdout.contains(legacy),
            "legacy flag {legacy} in:\n{stdout}"
        );
    }
}

#[test]
fn index_maintenance_rejects_removed_role_flags() {
    let (code, stdout, stderr) = output(&["index_maintenance", "--profile=online"]);
    assert_eq!(code, 2, "stdout: {stdout}\nstderr: {stderr}");
    assert!(stderr.contains("--profile"), "{stderr}");
}

#[test]
fn subscription_runner_help_comes_from_the_endpoint_parser() {
    let (code, stdout, stderr) = output(&["subscription_runner", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("subscription supervisor"), "{stdout}");
    assert!(stdout.contains("--runner-poll-ms"), "{stdout}");
}

#[test]
fn worker_help_comes_from_the_worker_parser() {
    let (code, stdout, stderr) = output(&["worker", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("--warehouse-prefix"), "{stdout}");
    assert!(stdout.contains("--bind"), "{stdout}");
    assert!(stdout.contains("--metrics-addr"), "{stdout}");
}

#[test]
fn subscribe_help_comes_from_the_subscriber_parser() {
    let (code, stdout, stderr) = output(&["subscribe", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("--source-url"), "{stdout}");
    assert!(stdout.contains("--subscription-id"), "{stdout}");
}

#[test]
fn top_level_version_reports_the_build_identity() {
    let (code, stdout, stderr) = output(&["--version"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("commit="), "{stdout}");
}
