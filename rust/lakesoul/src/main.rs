// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! One LakeSoul executable with role subcommands.
//!
//! `lakesoul pg_endpoint` is the PostgreSQL wire endpoint, `lakesoul worker`
//! is the distributed worker, `lakesoul subscribe` is a logical-replication
//! subscriber, `lakesoul index_runner` builds deferred indexes,
//! `lakesoul subscription_runner` supervises subscriber processes,
//! `lakesoul vector_maintenance` maintains vector indexes and
//! `lakesoul background_maintenance` runs compaction and cleanup.

mod vector_maintenance;

use std::ffi::OsString;

use clap::{Args, Parser, Subcommand};
use postgres_lakesoul::ChildCommands;

#[derive(Parser)]
#[command(
    name = "lakesoul",
    about = "LakeSoul PostgreSQL endpoint, worker, subscriber and background runners",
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
    /// Build pending indexes for tables with `index_maintenance = deferred`.
    #[command(name = "index_runner", disable_help_flag = true)]
    IndexRunner(Passthrough),
    /// Maintain vector indexes from the primary metadata queue.
    #[command(name = "vector_maintenance", disable_help_flag = true)]
    VectorMaintenance(Passthrough),
    /// Run only the subscription supervisor.
    #[command(name = "subscription_runner", disable_help_flag = true)]
    SubscriptionRunner(Passthrough),
    /// Run compaction and cleanup together.
    #[command(name = "background_maintenance", disable_help_flag = true)]
    BackgroundMaintenance(Passthrough),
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
    match Cli::parse().command {
        Command::PgEndpoint(passthrough) => run_endpoint(
            "lakesoul pg_endpoint",
            passthrough.args,
            ChildCommands {
                subscribe: vec![OsString::from("subscribe")],
                index_runner: vec![OsString::from("index_runner")],
            },
        ),
        Command::Worker(passthrough) => {
            lakesoul_worker::run_with_args("lakesoul worker", passthrough.args)
        }
        Command::Subscribe(passthrough) => {
            run_subscriber("lakesoul subscribe", passthrough.args)
        }
        Command::IndexRunner(passthrough) => {
            run_index_runner("lakesoul index_runner", passthrough.args)
        }
        Command::VectorMaintenance(passthrough) => vector_maintenance::run_with_args(
            "lakesoul vector_maintenance",
            passthrough.args,
        ),
        Command::SubscriptionRunner(passthrough) => run_subscription_runner(
            "lakesoul subscription_runner",
            passthrough.args,
            ChildCommands {
                subscribe: vec![OsString::from("subscribe")],
                ..ChildCommands::default()
            },
        ),
        Command::BackgroundMaintenance(passthrough) => {
            lakesoul_datafusion::background_maintenance::run_with_args(
                "lakesoul background_maintenance",
                passthrough.args,
            )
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

fn run_index_runner<I, T>(
    bin_name: &str,
    args: I,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    postgres_lakesoul::run_index_runner_with_args(bin_name, args)
        .map_err(|error| error.to_string().into())
}

fn run_subscription_runner<I, T>(
    bin_name: &str,
    args: I,
    child_commands: ChildCommands,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    postgres_lakesoul::run_subscription_runner_with_args(bin_name, args, child_commands)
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

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn top_level_help_lists_vector_maintenance() {
        let help = Cli::command().render_help().to_string();
        assert!(help.contains("vector_maintenance"), "{help}");
    }

    #[test]
    fn vector_maintenance_receives_its_role_arguments() {
        let args = [
            "--profile=maintenance",
            "--once",
            "--table-id",
            "table_a",
            "--object-store-options",
            "options.json",
        ];
        let cli = Cli::try_parse_from(
            ["lakesoul", "vector_maintenance"].into_iter().chain(args),
        )
        .unwrap();
        let Command::VectorMaintenance(passthrough) = cli.command else {
            panic!("expected vector maintenance role");
        };
        assert_eq!(
            passthrough.args,
            args.into_iter().map(OsString::from).collect::<Vec<_>>()
        );
    }

    #[test]
    fn vector_maintenance_help_reaches_the_role_parser() {
        let cli =
            Cli::try_parse_from(["lakesoul", "vector_maintenance", "--help"]).unwrap();
        let Command::VectorMaintenance(passthrough) = cli.command else {
            panic!("expected vector maintenance role");
        };
        assert_eq!(passthrough.args, vec![OsString::from("--help")]);
    }
}
