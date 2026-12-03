// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! One LakeSoul executable with role subcommands.
//!
//! `lakesoul pg_endpoint` is the PostgreSQL wire endpoint, `lakesoul worker`
//! is the distributed worker and `lakesoul subscribe` is a logical-replication
//! subscriber. The binary also answers to the old `postgres-lakesoul` and
//! `lakesoul-worker` names when invoked through a symlink, so existing
//! process managers keep working during an upgrade.

use std::ffi::{OsStr, OsString};
use std::path::Path;

use clap::{Args, Parser, Subcommand};
use postgres_lakesoul::ChildCommands;

#[derive(Parser)]
#[command(
    name = "lakesoul",
    about = "LakeSoul PostgreSQL endpoint, distributed worker and subscriber",
    version = lakesoul_build_info::VERSION_WITH_COMMIT,
    subcommand_required = true,
    arg_required_else_help = true,
    disable_help_subcommand = true
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the PostgreSQL wire endpoint.
    #[command(name = "pg_endpoint", disable_help_flag = true)]
    PgEndpoint(Passthrough),
    /// Run the distributed worker.
    #[command(name = "worker", disable_help_flag = true)]
    Worker(Passthrough),
    /// Run a logical-replication subscriber.
    #[command(name = "subscribe", disable_help_flag = true)]
    Subscribe(Passthrough),
}

/// Arguments after the role subcommand, passed unchanged to the role's own
/// parser so `--help`, `--version` and every existing flag keep working.
#[derive(Args)]
struct Passthrough {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<OsString>,
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Multi-call compatibility: `/app/postgres-lakesoul` and
    // `/app/lakesoul-worker` are symlinks to this binary in the image.
    if let Some(name) = invoked_name() {
        let mut args: Vec<OsString> = std::env::args_os().skip(1).collect();
        match name.as_str() {
            "postgres-lakesoul" => {
                // A supervisor child may carry the explicit role even under
                // the old name, so the same binary works when current_exe()
                // resolves a symlink or a copied file.
                match args.first().and_then(|arg| arg.to_str()) {
                    Some("pg_endpoint") => {
                        args.remove(0);
                    }
                    Some("subscribe") => {
                        args.remove(0);
                        return run_subscriber("postgres-lakesoul subscribe", args);
                    }
                    _ => {}
                }
                return run_endpoint(
                    "postgres-lakesoul",
                    args,
                    ChildCommands {
                        endpoint: vec![OsString::from("pg_endpoint")],
                        subscribe: vec![OsString::from("subscribe")],
                    },
                );
            }
            "lakesoul-worker" => {
                if args.first().and_then(|arg| arg.to_str()) == Some("worker") {
                    args.remove(0);
                }
                return lakesoul_worker::run_with_args("lakesoul-worker", args);
            }
            _ => {}
        }
    }

    match Cli::parse().command {
        Command::PgEndpoint(passthrough) => run_endpoint(
            "lakesoul pg_endpoint",
            passthrough.args,
            ChildCommands {
                endpoint: vec![OsString::from("pg_endpoint")],
                subscribe: vec![OsString::from("subscribe")],
            },
        ),
        Command::Worker(passthrough) => {
            lakesoul_worker::run_with_args("lakesoul worker", passthrough.args)
        }
        Command::Subscribe(passthrough) => {
            run_subscriber("lakesoul subscribe", passthrough.args)
        }
    }
}

fn run_subscriber<I, T>(
    bin_name: &str,
    args: I,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    postgres_lakesoul::run_subscriber_with_args(bin_name, args)
        .map_err(|error| error.to_string().into())
}

fn run_endpoint<I, T>(
    bin_name: &str,
    args: I,
    child_commands: ChildCommands,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    postgres_lakesoul::run_with_args(bin_name, args, child_commands)
        .map_err(|error| error.to_string().into())
}

/// The executable name this process was invoked as, without directories.
fn invoked_name() -> Option<String> {
    let arg0 = std::env::args_os().next()?;
    Path::new(&arg0)
        .file_name()
        .and_then(OsStr::to_str)
        .map(str::to_owned)
}
