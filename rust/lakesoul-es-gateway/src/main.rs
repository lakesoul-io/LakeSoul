// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `lakesoul-es-gateway` binary entry point.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use lakesoul_es_gateway::{GatewayConfig, build_router, build_state};

#[derive(Debug, Parser)]
#[command(
    name = "lakesoul-es-gateway",
    about = "Elasticsearch-compatible API gateway over LakeSoul"
)]
struct Args {
    /// TOML configuration file.
    #[arg(long, default_value = "lakesoul-es-gateway.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let config = GatewayConfig::load(&args.config)?;
    let listen = config.server.listen.clone();
    let state = build_state(config).await?;
    // The unified `lakesoul index_maintenance` runner owns both deferred text
    // and vector catch-up.  Stop it explicitly on the server's shutdown path
    // so it can release leases before the process exits.
    let maintenance = lakesoul_es_gateway::maintenance::spawn(
        &state.config.defaults,
        &state.config.lakesoul,
    );
    let router = build_router(state);

    let address: SocketAddr = listen.parse()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    tracing::info!("lakesoul-es-gateway listening on {address}");
    let served = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await;
    if let Some(maintenance) = maintenance {
        maintenance.stop().await;
    }
    served?;
    Ok(())
}

/// Wait for Ctrl-C or SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "failed to listen for Ctrl-C");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
