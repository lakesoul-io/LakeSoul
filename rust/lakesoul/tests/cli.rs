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
        "index_runner",
        "vector_maintenance",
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
    assert!(stdout.contains("--index-maintenance-runner"), "{stdout}");
}

#[test]
fn index_runner_help_comes_from_the_endpoint_parser() {
    let (code, stdout, stderr) = output(&["index_runner", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("Build pending indexes"), "{stdout}");
    assert!(stdout.contains("--index-maintenance-poll-ms"), "{stdout}");
    assert!(stdout.contains("--index-lease-ttl-ms"), "{stdout}");
}

#[test]
fn vector_maintenance_help_comes_from_the_maintenance_parser() {
    let (code, stdout, stderr) = output(&["vector_maintenance", "--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("lakesoul vector_maintenance"), "{stdout}");
    for flag in [
        "--profile <online|maintenance>",
        "--once",
        "--table-id",
        "--stats",
        "--trigger-consolidation",
        "--gc-vector-index-pages",
        "--object-store-options",
    ] {
        assert!(stdout.contains(flag), "missing {flag} in:\n{stdout}");
    }
    assert!(!stdout.contains("--microbatch"), "{stdout}");
}

#[test]
fn vector_maintenance_rejects_invalid_profile_before_connecting() {
    let (code, stdout, stderr) = output(&["vector_maintenance", "--profile=offline"]);
    assert_eq!(code, 2, "stdout: {stdout}\nstderr: {stderr}");
    assert!(stderr.contains("offline"), "{stderr}");
    assert!(stderr.contains("online, maintenance"), "{stderr}");
}

#[test]
fn vector_maintenance_keeps_gc_flag_dependencies() {
    let (code, stdout, stderr) = output(&[
        "vector_maintenance",
        "--gc-vector-index-pages",
        "--table-id",
        "table_a",
        "--gc-cursor-file",
        "/tmp/lakesoul-cli-test-gc.json",
    ]);
    assert_eq!(code, 2, "stdout: {stdout}\nstderr: {stderr}");
    assert!(stderr.contains("--apply-vector-gc"), "{stderr}");
}

#[test]
fn vector_maintenance_passes_advanced_flags_to_the_role() {
    let (code, stdout, stderr) = output(&[
        "vector_maintenance",
        "--profile=maintenance",
        "--microbatch",
        "--microbatch-max-wait-ms=0",
    ]);
    assert_eq!(code, 2, "stdout: {stdout}\nstderr: {stderr}");
    assert!(stderr.contains("--microbatch-max-wait-ms"), "{stderr}");
    assert!(stderr.contains("1..=60000"), "{stderr}");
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
