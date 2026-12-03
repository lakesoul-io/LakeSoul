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
fn top_level_help_lists_the_three_roles() {
    let (code, stdout, stderr) = output(&["--help"]);
    assert_eq!(code, 0, "stderr: {stderr}");
    for role in ["pg_endpoint", "worker", "subscribe"] {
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

#[cfg(unix)]
fn invoke_symlink(name: &str) -> (i32, String, String) {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().expect("tempdir");
    let link = dir.path().join(name);
    symlink(env!("CARGO_BIN_EXE_lakesoul"), &link).expect("symlink");
    let output = Command::new(&link)
        .arg("--version")
        .output()
        .expect("run symlink");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[cfg(unix)]
#[test]
fn old_endpoint_name_still_runs_the_endpoint() {
    let (code, stdout, stderr) = invoke_symlink("postgres-lakesoul");
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("commit="), "{stdout}");
}

#[cfg(unix)]
#[test]
fn old_worker_name_still_runs_the_worker() {
    let (code, stdout, stderr) = invoke_symlink("lakesoul-worker");
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("commit="), "{stdout}");
}
